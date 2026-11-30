package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ACL APIs (DescribeAcls 29, CreateAcls 30, DeleteAcls 31): the bridge's
// listeners have no authorizer (bridged clients connect over PLAINTEXT and
// nothing authorizes them), so the bridge answers these itself, as a Kafka
// broker with no `authorizer.class.name` does, and never asks the host.
//
// Source: apache/kafka tag 4.4.0, core/src/main/scala/kafka/server/AclApis.scala.
// With no authorizer, handleDescribeAcls answers error 54 SECURITY_DISABLED
// with "No Authorizer is configured on the broker"; handleCreateAcls and
// handleDeleteAcls answer every creation / filter with 54 and
// "No Authorizer is configured." (CreateAclsRequest.getErrorResponse,
// DeleteAclsRequest.getErrorResponse). Admin clients surface it as
// SecurityDisabledException; admin UIs show ACLs as not enabled.

const errSecurityDisabled int16 = 54

const (
	noAuthorizerDescribe = "No Authorizer is configured on the broker"
	noAuthorizerAlter    = "No Authorizer is configured."
)

func (r *Relay) describeACLs(h *hostCall, body []byte) ([]byte, bool, error) {
	if err := h.read(kmsg.NewPtrDescribeACLsRequest(), body); err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrDescribeACLsResponse())
	msg := noAuthorizerDescribe
	resp.ErrorCode, resp.ErrorMessage = errSecurityDisabled, &msg
	return reply(resp)
}

func (r *Relay) createACLs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrCreateACLsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrCreateACLsResponse())
	for range req.Creations {
		res := kmsg.NewCreateACLsResponseResult()
		msg := noAuthorizerAlter
		res.ErrorCode, res.ErrorMessage = errSecurityDisabled, &msg
		resp.Results = append(resp.Results, res)
	}
	return reply(resp)
}

func (r *Relay) deleteACLs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDeleteACLsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrDeleteACLsResponse())
	for range req.Filters {
		res := kmsg.NewDeleteACLsResponseResult()
		msg := noAuthorizerAlter
		res.ErrorCode, res.ErrorMessage = errSecurityDisabled, &msg
		resp.Results = append(resp.Results, res)
	}
	return reply(resp)
}
