package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// OrgClient is the organizations part of [APIClient]: the v1 org list and the
// members extension.
type OrgClient interface {
	ListOrgs(ctx context.Context) (api.OrgListResponse, error)
	CreateOrg(ctx context.Context, name string) (api.MemberOrgResponse, error)
	DeleteOrg(ctx context.Context, org string) (api.OrgDeletedResponse, error)
	TransferOrg(ctx context.Context, org, member string) (api.OrgTransferredResponse, error)
	OrgMembers(ctx context.Context, org string) (api.OrgMembersResponse, error)
	UpdateOrgMember(ctx context.Context, org, member string, req OrgMemberUpdate) (api.OrgMemberResponse, error)
	RemoveOrgMember(ctx context.Context, org, member string) (api.OrgMemberRemovedResponse, error)
	// CreateOrgInvite's answer holds the invite code: print it only where
	// org.go says.
	CreateOrgInvite(ctx context.Context, org, role string) (api.OrgInviteCreatedResponse, error)
	OrgInvites(ctx context.Context, org string) (api.OrgInvitesResponse, error)
	RevokeOrgInvite(ctx context.Context, org, id string) (api.OrgInviteRevokedResponse, error)
	AcceptOrgInvite(ctx context.Context, code string) (api.MemberOrgResponse, error)
	ReassignSandbox(ctx context.Context, org, sandboxID, member string) (api.SandboxReassignedResponse, error)
	FormerMemberSnapshots(ctx context.Context, org string) (api.OrgSnapshotsResponse, error)
	DeleteFormerMemberSnapshot(ctx context.Context, org, name string) (api.OrgSnapshotDeletedResponse, error)
}

// OrgMemberUpdate is the body of a change of a member. Members left out stay as
// they are; MaxActiveSandboxes set to a nil pointer removes the cap.
type OrgMemberUpdate struct {
	Role               string `json:"role,omitzero"`
	MaxActiveSandboxes **int  `json:"maxActiveSandboxes,omitzero"`
}

// orgPath returns the path of org, followed by parts under it, each escaped.
func orgPath(org string, parts ...string) string {
	path := api.PathExtOrgs + "/" + url.PathEscape(org)
	for _, part := range parts {
		path += "/" + url.PathEscape(part)
	}
	return path
}

// ListOrgs implements APIClient.
func (c *Client) ListOrgs(ctx context.Context) (api.OrgListResponse, error) {
	var out api.OrgListResponse
	err := c.do(ctx, http.MethodGet, api.PathOrgs, nil, nil, nil, &out, api.TypeOrgList)
	return out, err
}

// CreateOrg implements APIClient.
func (c *Client) CreateOrg(ctx context.Context, name string) (api.MemberOrgResponse, error) {
	var out api.MemberOrgResponse
	err := c.do(ctx, http.MethodPost, api.PathExtOrgs, nil, nil, map[string]string{"name": name}, &out, api.TypeOrgCreated)
	return out, err
}

// DeleteOrg implements APIClient.
func (c *Client) DeleteOrg(ctx context.Context, org string) (api.OrgDeletedResponse, error) {
	var out api.OrgDeletedResponse
	err := c.do(ctx, http.MethodDelete, orgPath(org), nil, nil, nil, &out, api.TypeOrgDeleted)
	return out, err
}

// TransferOrg implements APIClient.
func (c *Client) TransferOrg(ctx context.Context, org, member string) (api.OrgTransferredResponse, error) {
	var out api.OrgTransferredResponse
	err := c.do(ctx, http.MethodPost, orgPath(org, "transfer"), nil, nil, map[string]string{"member": member}, &out, api.TypeOrgTransferred)
	return out, err
}

// OrgMembers implements APIClient.
func (c *Client) OrgMembers(ctx context.Context, org string) (api.OrgMembersResponse, error) {
	var out api.OrgMembersResponse
	err := c.do(ctx, http.MethodGet, orgPath(org, "members"), nil, nil, nil, &out, api.TypeOrgMembers)
	return out, err
}

// UpdateOrgMember implements APIClient.
func (c *Client) UpdateOrgMember(ctx context.Context, org, member string, req OrgMemberUpdate) (api.OrgMemberResponse, error) {
	var out api.OrgMemberResponse
	err := c.do(ctx, http.MethodPatch, orgPath(org, "members", member), nil, nil, req, &out, api.TypeOrgMemberUpdated)
	return out, err
}

// RemoveOrgMember implements APIClient.
func (c *Client) RemoveOrgMember(ctx context.Context, org, member string) (api.OrgMemberRemovedResponse, error) {
	var out api.OrgMemberRemovedResponse
	err := c.do(ctx, http.MethodDelete, orgPath(org, "members", member), nil, nil, nil, &out, api.TypeOrgMemberRemoved)
	return out, err
}

// CreateOrgInvite implements APIClient.
func (c *Client) CreateOrgInvite(ctx context.Context, org, role string) (api.OrgInviteCreatedResponse, error) {
	var out api.OrgInviteCreatedResponse
	err := c.do(ctx, http.MethodPost, orgPath(org, "invites"), nil, nil, map[string]string{"role": role}, &out, api.TypeOrgInviteCreated)
	return out, err
}

// OrgInvites implements APIClient.
func (c *Client) OrgInvites(ctx context.Context, org string) (api.OrgInvitesResponse, error) {
	var out api.OrgInvitesResponse
	err := c.do(ctx, http.MethodGet, orgPath(org, "invites"), nil, nil, nil, &out, api.TypeOrgInvites)
	return out, err
}

// RevokeOrgInvite implements APIClient.
func (c *Client) RevokeOrgInvite(ctx context.Context, org, id string) (api.OrgInviteRevokedResponse, error) {
	var out api.OrgInviteRevokedResponse
	err := c.do(ctx, http.MethodDelete, orgPath(org, "invites", id), nil, nil, nil, &out, api.TypeOrgInviteRevoked)
	return out, err
}

// AcceptOrgInvite implements APIClient.
func (c *Client) AcceptOrgInvite(ctx context.Context, code string) (api.MemberOrgResponse, error) {
	var out api.MemberOrgResponse
	err := c.do(ctx, http.MethodPost, api.PathExtInviteAccept, nil, nil, map[string]string{"code": code}, &out, api.TypeOrgInviteAccepted)
	return out, err
}

// ReassignSandbox implements APIClient.
func (c *Client) ReassignSandbox(ctx context.Context, org, sandboxID, member string) (api.SandboxReassignedResponse, error) {
	var out api.SandboxReassignedResponse
	err := c.do(ctx, http.MethodPost, orgPath(org, "sandboxes", sandboxID, "reassign"), nil, nil,
		map[string]string{"member": member}, &out, api.TypeSandboxReassigned)
	return out, err
}

// FormerMemberSnapshots implements APIClient.
func (c *Client) FormerMemberSnapshots(ctx context.Context, org string) (api.OrgSnapshotsResponse, error) {
	var out api.OrgSnapshotsResponse
	err := c.do(ctx, http.MethodGet, orgPath(org, "saved-snapshots"), nil, nil, nil, &out, api.TypeOrgSnapshots)
	return out, err
}

// DeleteFormerMemberSnapshot implements APIClient.
func (c *Client) DeleteFormerMemberSnapshot(ctx context.Context, org, name string) (api.OrgSnapshotDeletedResponse, error) {
	var out api.OrgSnapshotDeletedResponse
	err := c.do(ctx, http.MethodDelete, orgPath(org, "saved-snapshots", name), nil, nil, nil, &out, api.TypeOrgSnapshotDeleted)
	return out, err
}
