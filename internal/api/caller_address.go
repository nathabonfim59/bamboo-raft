package api

// GET /api/v1/caller-address answers the address the server sees the request
// come from, so a client can put it in an allow list. The address is the one
// the per-IP request limit uses ([ClientAddr]): the TCP peer, or, behind a
// trusted proxy, the client the proxy forwarded. A header from any other peer
// is never read.

import (
	"net/http"
	"net/netip"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// PathCallerAddress is the caller-address route.
const PathCallerAddress = "/api/v1/caller-address"

// CallerAddressOptions configures the caller-address handler.
type CallerAddressOptions struct {
	// TrustedProxies are the prefixes of the proxies whose X-Forwarded-For
	// entries count; the same list the per-IP limit gets. Empty trusts no
	// peer.
	TrustedProxies []netip.Prefix
}

// CallerAddressResponse is the 200 envelope of GET /api/v1/caller-address.
// Address is null when the server cannot tell.
type CallerAddressResponse struct {
	SuccessBase
	Address *string `json:"address"`
}

// NewCallerAddressResponse builds the envelope for addr. An invalid (zero)
// address becomes null.
func NewCallerAddressResponse(addr netip.Addr) CallerAddressResponse {
	response := CallerAddressResponse{SuccessBase: success(TypeCallerAddress)}
	if addr.IsValid() {
		response.Address = new(addr.String())
	}
	return response
}

// NewCallerAddressHandler returns the GET /api/v1/caller-address handler. A
// request without an identity is 401 as everywhere; the route needs no more
// than the account.
func NewCallerAddressHandler(options CallerAddressOptions) http.HandlerFunc {
	trusted := append([]netip.Prefix(nil), options.TrustedProxies...)
	return func(w http.ResponseWriter, r *http.Request) {
		if _, apiErr := coreOwner(r); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
		apierr.Write(w, http.StatusOK, TypeCallerAddress, NewCallerAddressResponse(ClientAddr(r, trusted)))
	}
}

// RegisterCallerAddress adds the caller-address route to mux.
func RegisterCallerAddress(mux authz.Mux, handler http.HandlerFunc) {
	if handler != nil {
		mux.HandleFunc("GET "+PathCallerAddress, handler)
	}
}
