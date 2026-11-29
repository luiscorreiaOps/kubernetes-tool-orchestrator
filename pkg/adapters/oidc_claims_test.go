package adapters

import (
	"context"
	"errors"
	"testing"
)

func TestOIDCNestedIdentityClaims(t *testing.T) {
	for _, groupPath := range []string{"realm_access.roles", "resource_access.api.roles"} {
		t.Run(groupPath, func(t *testing.T) {
			f := newOIDCFixture(t, func(c *OIDCConfig) {
				c.Tenant, c.TenantClaim, c.ActorClaim = "", "identity.tenant", "identity.actor"
				c.GroupsClaim, c.RequiredGroups = groupPath, []string{"operator"}
			})
			claims := f.claims()
			claims["identity"] = map[string]any{"tenant": "tenant-a", "actor": "user-a"}
			claims["realm_access"] = map[string]any{"roles": []string{"operator"}}
			claims["resource_access"] = map[string]any{"api": map[string]any{"roles": []string{"operator"}}}
			check := func(want error) {
				t.Helper()
				subject, err := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims)))
				if !errors.Is(err, want) {
					t.Fatalf("want %v, got %v", want, err)
				}
				if err == nil && (subject.TenantID != "tenant-a" || subject.ActorID != "user-a") {
					t.Fatal(subject)
				}
			}
			check(nil)
			// Literal claim names always win, even when null or of the wrong type.
			claims[groupPath] = nil
			check(errOIDCGroups)
			claims[groupPath] = "operator"
			check(errOIDCGroups)
			claims[groupPath] = []string{"other"}
			check(errOIDCGroups)
			claims[groupPath] = []string{"operator"}
			claims["identity.actor"] = nil
			check(errOIDCClaim)
			delete(claims, "identity.actor")
			claims["identity"] = "not-an-object"
			check(errOIDCClaim)
		})
	}
}

func TestOIDCNestedClaimMissingOrNotObject(t *testing.T) {
	for _, value := range []any{nil, []any{"operator"}, "operator", 7, map[string]any{"other": []string{"operator"}}} {
		f := newOIDCFixture(t, func(c *OIDCConfig) { c.GroupsClaim, c.RequiredGroups = "access.roles", []string{"operator"} })
		claims := f.claims()
		claims["access"] = value
		if _, err := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims))); !errors.Is(err, errOIDCGroups) {
			t.Fatal(err)
		}
	}
}

func TestOIDCAuthorizedPartyDoesNotReplaceAudience(t *testing.T) {
	f := newOIDCFixture(t, nil)
	claims := f.claims()
	claims["aud"], claims["azp"] = "another-resource", testAudience
	if _, err := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims))); !errors.Is(err, errOIDCAudience) {
		t.Fatal(err)
	}
	delete(claims, "aud")
	if _, err := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims))); !errors.Is(err, errOIDCAudience) {
		t.Fatal(err)
	}
}
