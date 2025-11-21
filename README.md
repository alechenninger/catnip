# Catnip 🐱🌿

Catnip is a Proof of Concept (PoC) wrapper for [SpiceDB](https://github.com/authzed/spicedb) that simplifies consistency management in distributed architectures by encapsulating ZedTokens.

## Problem

In SpiceDB, consistency is managed via **ZedTokens** (zookies). To ensure "Read Your Writes" consistency, clients must pass the ZedToken returned from a Write back into subsequent Read requests (`at_least_as_fresh`).

In a single application, this is a best practice and relatively straightforward: the app simply threads the token from the write response to the subsequent read.

However, this pattern becomes difficult in **distributed architectures** where:
1.  **Multiple Applications**: Service A writes data, but Service B needs to check permissions immediately.
2.  **Separate Management Plane**: Access control changes happen in a centralized service, while data planes need to enforce them instantly.

In these scenarios, coordinating the latest ZedToken across services is complex.

## Solution?

Catnip abstracts this away by anchoring ZedTokens to a **Common Node** (e.g., an Organization) in the permission graph.

### How it Works

1.  **Writes**: When you write tuples, Catnip automatically:
    *   Identifies the "Anchor" node for the modified resources (e.g., finds the Organization a Document belongs to).
    *   Updates a special `latest_sync` tuple on that Anchor to point to the new ZedToken.

2.  **Reads**: When you check permissions or look up resources, Catnip:
    *   Quickly looks up the Anchor for the target resource.
    *   Fetches the ZedToken stored on that Anchor.
    *   Executes your query using that token with `at_least_as_fresh` consistency.

This ensures that all reads within an Anchor's scope (e.g., within an Organization) are consistent with the latest write to that scope, without the client application needing to track tokens manually.

### Trade-offs & Performance

This approach introduces significant latency overhead and scalability concerns:

**Read Path**:
1.  **Read Amplification**: Every application read incurs **2 additional lookups**:
    *   1x Anchor Resolution (Minimize Latency).
    *   1x Token Fetch (Fully Consistent).
2.  **Consistency Cost**: The Token Fetch must be **strongly consistent**, forcing a linearizable read from the datastore for every check.

**Write Path**:
1.  **Write Amplification**: Every application write incurs:
    *   1x Anchor Resolution (Minimize Latency).
    *   1x Anchor Update (Write Relationship).
2.  **Coordination Cost**: To ensure the anchor points to the *latest* token, concurrent writers must coordinate.

NOTE: It is worth remembering some of this amplification comes at the "savings" of callers _not_ having to do additional work.

It is not clear if this pattern would perform well enough for real-world, high-scale use cases. Further research is needed to find optimizations (e.g., caching anchor lookups) that retain useful consistency guarantees without such a high penalty.

## Usage

```go
// Configure how resources map to anchors
config := catnip.CatnipConfig{
    AnchorTagResourceType: "organization",
    AnchorTagRelation:     "latest_sync",
    AnchorSubjectType:     "zedtoken",
    ResourceToAnchorMap: map[string]string{
        "document": "org_perm", // Uses 'org_perm' on document to find organization
    },
}

// Wrap the standard client
client := catnip.NewClient(standardClient, config)

// Write (Tokens are handled automatically)
client.WriteRelationships(...)

// Read (Automatically consistent with latest write in the org)
client.CheckPermission(...)
```
