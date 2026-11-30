package relay

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// ---------- CreateTopics ----------

func createReq() *kmsg.CreateTopicsRequest {
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 20000
	pay := kmsg.NewCreateTopicsRequestTopic()
	pay.Topic, pay.NumPartitions, pay.ReplicationFactor = "payments", 3, 3
	cfg := kmsg.NewCreateTopicsRequestTopicConfig()
	cfg.Name, cfg.Value = "cleanup.policy", strp("compact")
	pay.Configs = []kmsg.CreateTopicsRequestTopicConfig{cfg}
	big := kmsg.NewCreateTopicsRequestTopic()
	big.Topic, big.NumPartitions, big.ReplicationFactor = "big", 500, -1
	gone := kmsg.NewCreateTopicsRequestTopic()
	gone.Topic, gone.NumPartitions, gone.ReplicationFactor = "gone", 1, 1
	req.Topics = []kmsg.CreateTopicsRequestTopic{pay, big, gone}
	return req
}

const recordedCreate = `{"topics":[
  {"name":"payments","error":0,"message":null,"topicId":"` + paymUUID + `","numPartitions":3,"replicationFactor":3},
  {"name":"big","error":44,"message":"over the 12 partition cap","topicId":"","numPartitions":-1,"replicationFactor":-1}]}`

func TestCreateTopics(t *testing.T) {
	for _, v := range []int16{2, 7} {
		f := (&fakeHost{}).answer(recordedCreate)
		r := New(f)
		req := createReq()
		req.ValidateOnly = v == 7
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "createTopics" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		validate := "false"
		if v == 7 {
			validate = "true"
		}
		jsonEq(t, c.msg.Body, `{"timeoutMs":20000,"validateOnly":`+validate+`,"topics":[
			{"name":"payments","numPartitions":3,"replicationFactor":3,"configs":[{"name":"cleanup.policy","value":"compact"}]},
			{"name":"big","numPartitions":500,"replicationFactor":-1,"configs":[]},
			{"name":"gone","numPartitions":1,"replicationFactor":1,"configs":[]}]}`)
		resp := kmsg.NewPtrCreateTopicsResponse()
		decode(t, resp, v, b)
		tp := resp.Topics
		if len(tp) != 3 || tp[0].Topic != "payments" || tp[0].ErrorCode != 0 || tp[0].ErrorMessage != nil {
			t.Fatalf("v%d topics %+v", v, tp)
		}
		if tp[1].ErrorCode != 44 || tp[1].ErrorMessage == nil || *tp[1].ErrorMessage != "over the 12 partition cap" {
			t.Fatalf("v%d big %+v", v, tp[1])
		}
		if tp[2].Topic != "gone" || tp[2].ErrorCode != 7 {
			t.Fatalf("v%d left out by the host: %+v", v, tp[2])
		}
		if v == 7 {
			if tp[0].TopicID != paymID || tp[0].NumPartitions != 3 || tp[0].ReplicationFactor != 3 || tp[1].NumPartitions != -1 {
				t.Fatalf("v7 %+v", tp)
			}
			if n, ok := r.nameOf(paymID); !ok || n != "payments" {
				t.Fatalf("created topic id not learned: %q %v", n, ok)
			}
		}
	}
}

func TestCreateTopicsFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		for _, v := range []int16{2, 7} {
			r := New((&fakeHost{}).fail(err))
			b, _ := do(t, r, createReq(), v)
			resp := kmsg.NewPtrCreateTopicsResponse()
			decode(t, resp, v, b)
			if len(resp.Topics) != 3 {
				t.Fatalf("%v v%d: %+v", err, v, resp)
			}
			for _, tp := range resp.Topics {
				if tp.ErrorCode != 7 {
					t.Fatalf("%v v%d: %+v", err, v, tp)
				}
			}
		}
	}
}

// ---------- DescribeConfigs ----------

func describeReq() *kmsg.DescribeConfigsRequest {
	req := kmsg.NewPtrDescribeConfigsRequest()
	topic := kmsg.NewDescribeConfigsRequestResource()
	topic.ResourceType, topic.ResourceName = kmsg.ConfigResourceTypeTopic, "orders"
	broker := kmsg.NewDescribeConfigsRequestResource()
	broker.ResourceType, broker.ResourceName = kmsg.ConfigResourceTypeBroker, "1"
	broker.ConfigNames = []string{"broker.rack", "min.insync.replicas"}
	missing := kmsg.NewDescribeConfigsRequestResource()
	missing.ResourceType, missing.ResourceName = kmsg.ConfigResourceTypeTopic, "nope"
	req.Resources = []kmsg.DescribeConfigsRequestResource{topic, broker, missing}
	return req
}

const recordedDescribe = `{"resources":[
  {"type":2,"name":"orders","error":0,"configs":[
    {"name":"cleanup.policy","value":"delete","readOnly":false,"isDefault":true,"isSensitive":false},
    {"name":"retention.ms","value":"60000","readOnly":false,"isDefault":false,"isSensitive":false}]},
  {"type":4,"name":"1","error":0,"configs":[
    {"name":"broker.rack","value":null,"readOnly":true,"isDefault":false,"isSensitive":false}]},
  {"type":2,"name":"nope","error":3,"message":"unknown topic","configs":[]}]}`

func TestDescribeConfigs(t *testing.T) {
	for _, v := range []int16{1, 4} {
		f := (&fakeHost{}).answer(recordedDescribe)
		r := New(f)
		b, _ := do(t, r, describeReq(), v)
		c := f.only(t)
		if c.msg.API != "describeConfigs" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"resources":[{"type":2,"name":"orders","configNames":null},
			{"type":4,"name":"1","configNames":["broker.rack","min.insync.replicas"]},{"type":2,"name":"nope","configNames":null}]}`)
		resp := kmsg.NewPtrDescribeConfigsResponse()
		decode(t, resp, v, b)
		rs := resp.Resources
		if len(rs) != 3 || rs[0].ResourceType != 2 || rs[0].ResourceName != "orders" || rs[0].ErrorCode != 0 || len(rs[0].Configs) != 2 {
			t.Fatalf("v%d resources %+v", v, rs)
		}
		c0, c1 := rs[0].Configs[0], rs[0].Configs[1]
		if c0.Name != "cleanup.policy" || *c0.Value != "delete" || c0.Source != kmsg.ConfigSourceDefaultConfig || c0.ReadOnly ||
			c1.Source != kmsg.ConfigSourceDynamicTopicConfig || len(c0.ConfigSynonyms) != 0 || c0.ConfigType != 0 {
			t.Fatalf("v%d topic configs %+v", v, rs[0].Configs)
		}
		bc := rs[1].Configs[0]
		if bc.Name != "broker.rack" || bc.Value != nil || !bc.ReadOnly || bc.Source != kmsg.ConfigSourceStaticBrokerConfig {
			t.Fatalf("v%d broker config %+v", v, bc)
		}
		if rs[2].ErrorCode != 3 || rs[2].ErrorMessage == nil || *rs[2].ErrorMessage != "unknown topic" {
			t.Fatalf("v%d missing %+v", v, rs[2])
		}
	}
}

func TestDescribeConfigsFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, describeReq(), 4)
		resp := kmsg.NewPtrDescribeConfigsResponse()
		decode(t, resp, 4, b)
		if len(resp.Resources) != 3 {
			t.Fatalf("%v: %+v", err, resp)
		}
		for _, rs := range resp.Resources {
			if rs.ErrorCode != 7 || len(rs.Configs) != 0 {
				t.Fatalf("%v: %+v", err, rs)
			}
		}
	}
}

// ---------- DescribeCluster ----------

func TestDescribeCluster(t *testing.T) {
	for _, v := range []int16{0, 2} {
		f := (&fakeHost{}).answer(`{"error":0,"clusterId":"monedula-sim","controllerId":1,"brokers":[
			{"nodeId":1,"host":"127.0.0.1","port":19092,"rack":"rack-a"},{"nodeId":2,"host":"127.0.0.1","port":19093,"rack":null}]}`)
		r := New(f)
		b, _ := do(t, r, kmsg.NewPtrDescribeClusterRequest(), v)
		c := f.only(t)
		if c.msg.API != "describeCluster" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{}`)
		resp := kmsg.NewPtrDescribeClusterResponse()
		decode(t, resp, v, b)
		br := resp.Brokers
		if resp.ErrorCode != 0 || resp.ClusterID != "monedula-sim" || resp.ControllerID != 1 || len(br) != 2 ||
			br[0].NodeID != 1 || br[0].Port != 19092 || br[0].Rack == nil || *br[0].Rack != "rack-a" || br[1].Rack != nil {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

func TestDescribeClusterMessageAndFallback(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":56,"message":"not now","clusterId":"","controllerId":-1,"brokers":[]}`)
	r := New(f)
	b, _ := do(t, r, kmsg.NewPtrDescribeClusterRequest(), 1)
	resp := kmsg.NewPtrDescribeClusterResponse()
	decode(t, resp, 1, b)
	if resp.ErrorCode != 56 || resp.ErrorMessage == nil || *resp.ErrorMessage != "not now" {
		t.Fatalf("resp %+v", resp)
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, kmsg.NewPtrDescribeClusterRequest(), 2)
		resp := kmsg.NewPtrDescribeClusterResponse()
		decode(t, resp, 2, b)
		if resp.ErrorCode != 7 || resp.ControllerID != -1 || len(resp.Brokers) != 0 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}
