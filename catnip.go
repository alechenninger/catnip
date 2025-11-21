package catnip

import (
	"context"
	"fmt"
	"io"
	"time"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"
	"github.com/authzed/authzed-go/v1"
	"github.com/cenkalti/backoff/v4"
)

// CatnipConfig defines the configuration for the Catnip wrapper.
type CatnipConfig struct {
	// AnchorTagResourceType is the common node type (e.g., "organization").
	AnchorTagResourceType string

	// AnchorTagRelation is the relation on the anchor to store the token (e.g., "latest_sync").
	AnchorTagRelation string

	// AnchorSubjectType is the type used to store the token value (e.g., "zedtoken").
	AnchorSubjectType string

	// ResourceToAnchorMap maps ResourceType -> Permission used to find the anchor for a given resource.
	ResourceToAnchorMap map[string]string
}

// Client is a wrapper around the SpiceDB client that manages ZedTokens via a common anchor node.
type Client struct {
	delegate *authzed.Client
	config   CatnipConfig
}

// NewClient creates a new Catnip client.
func NewClient(delegate *authzed.Client, config CatnipConfig) *Client {
	return &Client{
		delegate: delegate,
		config:   config,
	}
}

// Close closes the underlying client.
func (c *Client) Close() error {
	return c.delegate.Close()
}

// WriteRelationships writes the relationships to SpiceDB and updates the anchor token.
func (c *Client) WriteRelationships(ctx context.Context, req *v1.WriteRelationshipsRequest) (*v1.WriteRelationshipsResponse, error) {
	// 1. Execute the write
	resp, err := c.delegate.WriteRelationships(ctx, req)
	if err != nil {
		return nil, err
	}

	// 2. Identify touched anchors and update them
	anchors := make(map[string]struct{})

	for _, update := range req.Updates {
		resource := update.Relationship.Resource
		perm, ok := c.config.ResourceToAnchorMap[resource.ObjectType]
		if !ok {
			continue
		}

		// Use AtLeastAsFresh with the just-written token
		consistency := &v1.Consistency{
			Requirement: &v1.Consistency_AtLeastAsFresh{
				AtLeastAsFresh: resp.WrittenAt,
			},
		}

		anchorID, err := c.findAnchor(ctx, resource, perm, consistency)
		if err != nil {
			return nil, fmt.Errorf("failed to find anchor for %s:%s: %w", resource.ObjectType, resource.ObjectId, err)
		}
		if anchorID != "" {
			anchors[anchorID] = struct{}{}
		}
	}

	// 3. Update each found anchor
	for anchorID := range anchors {
		if err := c.updateAnchorToken(ctx, anchorID, resp.WrittenAt.Token); err != nil {
			return nil, fmt.Errorf("failed to update anchor token for %s: %w", anchorID, err)
		}
	}

	return resp, nil
}

// CheckPermission checks permission with anchor-based consistency optimization.
func (c *Client) CheckPermission(ctx context.Context, req *v1.CheckPermissionRequest) (*v1.CheckPermissionResponse, error) {
	// Try optimization
	token, err := c.getAnchorToken(ctx, req.Resource)
	if err == nil && token != "" {
		req.Consistency = &v1.Consistency{
			Requirement: &v1.Consistency_AtLeastAsFresh{
				AtLeastAsFresh: &v1.ZedToken{Token: token},
			},
		}
		resp, err := c.delegate.CheckPermission(ctx, req)
		if err == nil {
			return resp, nil
		}
		// If error, log? and fallthrough
	}

	// Fallback
	req.Consistency = &v1.Consistency{
		Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
	}
	return c.delegate.CheckPermission(ctx, req)
}

// LookupSubjects looks up subjects with anchor-based consistency optimization.
func (c *Client) LookupSubjects(ctx context.Context, req *v1.LookupSubjectsRequest) (v1.PermissionsService_LookupSubjectsClient, error) {
	token, err := c.getAnchorToken(ctx, req.Resource)
	if err == nil && token != "" {
		req.Consistency = &v1.Consistency{
			Requirement: &v1.Consistency_AtLeastAsFresh{
				AtLeastAsFresh: &v1.ZedToken{Token: token},
			},
		}
		stream, err := c.delegate.LookupSubjects(ctx, req)
		if err == nil {
			return stream, nil
		}
	}

	req.Consistency = &v1.Consistency{
		Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
	}
	return c.delegate.LookupSubjects(ctx, req)
}

// LookupResources looks up resources with anchor-based consistency optimization.
// For LookupResources, we try to find the anchor for the Subject.
func (c *Client) LookupResources(ctx context.Context, req *v1.LookupResourcesRequest) (v1.PermissionsService_LookupResourcesClient, error) {
	var token string
	var err error

	// Only support Subject Reference for now (not User filter which is deprecated/legacy in some contexts or just unsupported for anchor lookup if it's wildcards)
	if req.Subject.Object != nil {
		token, err = c.getAnchorToken(ctx, req.Subject.Object)
	}

	if err == nil && token != "" {
		req.Consistency = &v1.Consistency{
			Requirement: &v1.Consistency_AtLeastAsFresh{
				AtLeastAsFresh: &v1.ZedToken{Token: token},
			},
		}
		stream, err := c.delegate.LookupResources(ctx, req)
		if err == nil {
			return stream, nil
		}
	}

	req.Consistency = &v1.Consistency{
		Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
	}
	return c.delegate.LookupResources(ctx, req)
}

func (c *Client) getAnchorToken(ctx context.Context, resource *v1.ObjectReference) (string, error) {
	perm, ok := c.config.ResourceToAnchorMap[resource.ObjectType]
	if !ok {
		return "", nil
	}

	// 1. Resolve Anchor (Minimize Latency)
	anchorID, err := c.findAnchor(ctx, resource, perm, &v1.Consistency{
		Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
	})
	// Fallback: If not found, retry with Fully Consistent
	if err == nil && anchorID == "" {
		anchorID, err = c.findAnchor(ctx, resource, perm, &v1.Consistency{
			Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true},
		})
	}
	if err != nil || anchorID == "" {
		return "", err
	}

	// 2. Read Token (Fully Consistent)
	// Single read of the anchor's latest_sync
	readResp, err := c.delegate.ReadRelationships(ctx, &v1.ReadRelationshipsRequest{
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true},
		},
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType:       c.config.AnchorTagResourceType,
			OptionalResourceId: anchorID,
			OptionalRelation:   c.config.AnchorTagRelation,
			OptionalSubjectFilter: &v1.SubjectFilter{
				SubjectType: c.config.AnchorSubjectType,
			},
		},
	})
	if err != nil {
		return "", err
	}

	resp, err := readResp.Recv()
	if err != nil {
		if err == io.EOF {
			return "", nil // No token found
		}
		return "", err
	}

	return resp.Relationship.Subject.Object.ObjectId, nil
}

func (c *Client) findAnchor(ctx context.Context, resource *v1.ObjectReference, permission string, consistency *v1.Consistency) (string, error) {
	stream, err := c.delegate.LookupSubjects(ctx, &v1.LookupSubjectsRequest{
		Consistency:       consistency,
		Resource:          resource,
		Permission:        permission,
		SubjectObjectType: c.config.AnchorTagResourceType,
	})
	if err != nil {
		return "", err
	}

	var anchorID string
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
		if resp.Subject.SubjectObjectId != "" {
			anchorID = resp.Subject.SubjectObjectId
			break
		}
	}

	if anchorID == "" {
		return "", nil
	}

	return anchorID, nil
}

func (c *Client) updateAnchorToken(ctx context.Context, anchorID string, newToken string) error {
	op := func() error {
		readResp, err := c.delegate.ReadRelationships(ctx, &v1.ReadRelationshipsRequest{
			Consistency: &v1.Consistency{
				Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true},
			},
			RelationshipFilter: &v1.RelationshipFilter{
				ResourceType:       c.config.AnchorTagResourceType,
				OptionalResourceId: anchorID,
				OptionalRelation:   c.config.AnchorTagRelation,
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType: c.config.AnchorSubjectType,
				},
			},
		})
		if err != nil {
			return err
		}

		var oldTokenSubjects []*v1.SubjectReference
		for {
			resp, err := readResp.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			oldTokenSubjects = append(oldTokenSubjects, resp.Relationship.Subject)
		}

		var updates []*v1.RelationshipUpdate
		var preconditions []*v1.Precondition

		newRel := &v1.Relationship{
			Resource: &v1.ObjectReference{
				ObjectType: c.config.AnchorTagResourceType,
				ObjectId:   anchorID,
			},
			Relation: c.config.AnchorTagRelation,
			Subject: &v1.SubjectReference{
				Object: &v1.ObjectReference{
					ObjectType: c.config.AnchorSubjectType,
					ObjectId:   newToken,
				},
			},
		}

		if len(oldTokenSubjects) > 0 {
			alreadyExists := false
			for _, sub := range oldTokenSubjects {
				if sub.Object.ObjectId == newToken {
					alreadyExists = true
				}
				updates = append(updates, &v1.RelationshipUpdate{
					Operation: v1.RelationshipUpdate_OPERATION_DELETE,
					Relationship: &v1.Relationship{
						Resource: newRel.Resource,
						Relation: newRel.Relation,
						Subject:  sub,
					},
				})
				preconditions = append(preconditions, &v1.Precondition{
					Operation: v1.Precondition_OPERATION_MUST_MATCH,
					Filter: &v1.RelationshipFilter{
						ResourceType:       newRel.Resource.ObjectType,
						OptionalResourceId: newRel.Resource.ObjectId,
						OptionalRelation:   newRel.Relation,
						OptionalSubjectFilter: &v1.SubjectFilter{
							SubjectType:       sub.Object.ObjectType,
							OptionalSubjectId: sub.Object.ObjectId,
							OptionalRelation:  &v1.SubjectFilter_RelationFilter{Relation: sub.OptionalRelation},
						},
					},
				})
			}

			if alreadyExists && len(oldTokenSubjects) == 1 {
				return nil
			}
		}

		updates = append(updates, &v1.RelationshipUpdate{
			Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
			Relationship: newRel,
		})

		_, err = c.delegate.WriteRelationships(ctx, &v1.WriteRelationshipsRequest{
			Updates:               updates,
			OptionalPreconditions: preconditions,
		})
		return err
	}

	expBackoff := backoff.NewExponentialBackOff()
	expBackoff.MaxElapsedTime = 5 * time.Second

	return backoff.Retry(op, expBackoff)
}
