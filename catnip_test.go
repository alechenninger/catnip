package catnip

import (
	"context"
	"os"
	"testing"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"
	"github.com/authzed/authzed-go/v1"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const testSchema = `definition user {}
definition zedtoken {}

definition organization {
	relation member: user
	relation latest_sync: zedtoken
	permission self = member + latest_sync
}

definition document {
	relation org: organization
	permission view = org->member
	permission org_perm = org
}
`

// Mock token auth for preshared key
type tokenAuth struct {
	token string
}

func (t tokenAuth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + t.token,
	}, nil
}

func (t tokenAuth) RequireTransportSecurity() bool {
	return false
}

func setupSpiceDB(t *testing.T) (*authzed.Client, string) {
	// Force Ryuk disabled for now
	shouldDisableRyuk := true
	if shouldDisableRyuk {
		os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	}

	ctx := context.Background()
	req := testcontainers.ContainerRequest{
		Image:        "authzed/spicedb:latest",
		ExposedPorts: []string{"50051/tcp"},
		Cmd: []string{
			"serve",
			"--grpc-preshared-key=somerandomkey",
			"--datastore-engine=memory",
			"--datastore-revision-quantization-interval=5s", // Force high quantization to simulate lag
		},
		WaitingFor: wait.ForLog("grpc server started serving"),
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		container.Terminate(ctx)
	})

	endpoint, err := container.PortEndpoint(ctx, "50051/tcp", "")
	require.NoError(t, err)

	client, err := authzed.NewClient(
		endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(tokenAuth{token: "somerandomkey"}),
	)
	require.NoError(t, err)

	// Write schema
	_, err = client.WriteSchema(ctx, &v1.WriteSchemaRequest{
		Schema: testSchema,
	})
	require.NoError(t, err)

	return client, endpoint
}

func TestCatnipFlow(t *testing.T) {
	client, _ := setupSpiceDB(t)

	catnipClient := NewClient(client, CatnipConfig{
		AnchorTagResourceType: "organization",
		AnchorTagRelation:     "latest_sync",
		AnchorSubjectType:     "zedtoken",
		ResourceToAnchorMap: map[string]string{
			"document": "org_perm",
		},
	})
	defer catnipClient.Close()

	ctx := context.Background()

	// 1. Add Org & User (Alice)
	_, err := client.WriteRelationships(ctx, &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			tuple("organization", "acme", "member", "user", "alice"),
		},
	})
	require.NoError(t, err)

	// Pre-check: Should have NO permission (document doesn't exist)
	checkResp, err := catnipClient.CheckPermission(ctx, &v1.CheckPermissionRequest{
		Resource:   &v1.ObjectReference{ObjectType: "document", ObjectId: "doc1"},
		Permission: "view",
		Subject:    &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "alice"}},
	})
	require.NoError(t, err)
	require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_NO_PERMISSION, checkResp.Permissionship)

	// 2. Add Document linked to Org via Catnip
	// This generates the permission (via org->member) AND updates the Anchor token
	_, err = catnipClient.WriteRelationships(ctx, &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			tuple("document", "doc1", "org", "organization", "acme"),
		},
	})
	require.NoError(t, err)

	// 3. Immediately Check Permission via Catnip
	checkResp, err = catnipClient.CheckPermission(ctx, &v1.CheckPermissionRequest{
		Resource:   &v1.ObjectReference{ObjectType: "document", ObjectId: "doc1"},
		Permission: "view",
		Subject:    &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "alice"}},
	})
	require.NoError(t, err)
	require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION, checkResp.Permissionship)
}

func TestWithoutCatnip(t *testing.T) {
	client, _ := setupSpiceDB(t)
	ctx := context.Background()

	// 1. Add Org & User
	_, err := client.WriteRelationships(ctx, &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			tuple("organization", "acme2", "member", "user", "bob"),
		},
	})
	require.NoError(t, err)

	// Pre-check: Should have NO permission (document doesn't exist)
	// This primes the cache/quantized snapshot at the "before" state.
	checkResp, err := client.CheckPermission(ctx, &v1.CheckPermissionRequest{
		Resource:   &v1.ObjectReference{ObjectType: "document", ObjectId: "doc2"},
		Permission: "view",
		Subject:    &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "bob"}},
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
		},
	})
	require.NoError(t, err)
	require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_NO_PERMISSION, checkResp.Permissionship)

	// 2. Add Document (Raw Client)
	// We ignore the returned token!
	_, err = client.WriteRelationships(ctx, &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			tuple("document", "doc2", "org", "organization", "acme2"),
		},
	})
	require.NoError(t, err)

	// 3. Immediately Check with MinimizeLatency
	// With quantization enabled, and having JUST primed the cache with a NO_PERMISSION check,
	// this subsequent check is highly likely to reuse the cached/quantized snapshot
	// and return NO_PERMISSION again, even though the write happened.
	checkResp, err = client.CheckPermission(ctx, &v1.CheckPermissionRequest{
		Resource:   &v1.ObjectReference{ObjectType: "document", ObjectId: "doc2"},
		Permission: "view",
		Subject:    &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "bob"}},
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_MinimizeLatency{MinimizeLatency: true},
		},
	})
	require.NoError(t, err)
	t.Logf("MinimizeLatency result: %s", checkResp.Permissionship)

	// Assert that it FAILS to see the new permission (demonstrating staleness)
	require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_NO_PERMISSION, checkResp.Permissionship)
}

func tuple(resType, resID, relation, subType, subID string) *v1.RelationshipUpdate {
	return &v1.RelationshipUpdate{
		Operation: v1.RelationshipUpdate_OPERATION_TOUCH,
		Relationship: &v1.Relationship{
			Resource: &v1.ObjectReference{ObjectType: resType, ObjectId: resID},
			Relation: relation,
			Subject:  &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: subType, ObjectId: subID}},
		},
	}
}
