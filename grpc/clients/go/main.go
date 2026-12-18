// The M5 scenario, Go edition.
//
// Uses only the stubs protoc-gen-go and protoc-gen-go-grpc generate from
// grpc/proto/redistower/v1/*.proto, plus google.golang.org/grpc. There is
// deliberately no wrapper layer: every call below is the raw generated
// surface.
//
// Prints one normalized line per step. clients/python/scenario.py prints the
// same lines; clients/run.sh diffs the two transcripts.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	codepb "google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "redistower.example/clients/go/gen/redistower/v1"
)

// Every call gets a deadline, so a hung step fails instead of hanging run.sh.
const callTimeout = 10 * time.Second

var scenarioKeys = [][]byte{
	[]byte("m5:str"),
	[]byte("m5:empty"),
	[]byte("m5:bin"),
	[]byte("m5:ttl"),
	[]byte("m5:hash"),
	[]byte("m5:zset"),
	[]byte("m5:stream"),
}

func emit(step, text string) {
	fmt.Printf("%s %s\n", step, text)
}

// q renders bytes as a double-quoted string: printable ASCII as is, the rest
// \xNN.
func q(data []byte) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, c := range data {
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c >= 0x20 && c < 0x7f:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "\\x%02x", c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// opt renders an `optional bytes` field: <absent> or the quoted value. In Go
// the only presence signal is a nil slice.
func opt(value []byte) string {
	if value == nil {
		return "<absent>"
	}
	return q(value)
}

// render prints the dynamic Value, recursively, as kind:payload.
func render(value *pb.Value) string {
	list := func(values []*pb.Value) string {
		parts := make([]string, len(values))
		for i, v := range values {
			parts[i] = render(v)
		}
		return strings.Join(parts, ", ")
	}
	switch kind := value.GetKind().(type) {
	case nil:
		return "unset"
	case *pb.Value_Null:
		return "null"
	case *pb.Value_Data:
		return "data:" + q(kind.Data)
	case *pb.Value_Status:
		return "status:" + q([]byte(kind.Status))
	case *pb.Value_Integer:
		return fmt.Sprintf("integer:%d", kind.Integer)
	case *pb.Value_Double:
		return fmt.Sprintf("double:%.3f", kind.Double)
	case *pb.Value_Boolean:
		return fmt.Sprintf("boolean:%t", kind.Boolean)
	case *pb.Value_BigNumber:
		return "big_number:" + kind.BigNumber
	case *pb.Value_Array:
		return "array[" + list(kind.Array.GetValues()) + "]"
	case *pb.Value_Set:
		return "set[" + list(kind.Set.GetValues()) + "]"
	case *pb.Value_Map:
		parts := make([]string, len(kind.Map.GetEntries()))
		for i, e := range kind.Map.GetEntries() {
			parts[i] = render(e.GetKey()) + " => " + render(e.GetValue())
		}
		return "map{" + strings.Join(parts, ", ") + "}"
	case *pb.Value_Error:
		return fmt.Sprintf("error:%s:%s", kind.Error.GetPrefix(), q([]byte(kind.Error.GetMessage())))
	default:
		panic(fmt.Sprintf("unknown Value kind %T", kind))
	}
}

// kindName is what Python's WhichOneof("kind") returns. Go has no equivalent
// short of reflection, so the scenario spells out the one case it prints.
func kindName(value *pb.Value) string {
	if _, ok := value.GetKind().(*pb.Value_Integer); ok {
		return "integer"
	}
	return fmt.Sprintf("%T", value.GetKind())
}

// codeName is the canonical UPPER_SNAKE name. grpc-go's own codes.Code prints
// "FailedPrecondition" and "Canceled", so borrow the enum from google.rpc.
func codeName(err error) string {
	c := status.Code(err)
	return fmt.Sprintf("code=%s(%d)", codepb.Code(c).String(), c)
}

// describeError prints the status code, then the ErrorInfo detail from
// grpc-status-details-bin.
func describeError(err error) string {
	st := status.Convert(err)
	line := codeName(err)
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			line += fmt.Sprintf(" domain=%s reason=%s", info.GetDomain(), info.GetReason())
		}
	}
	return line + " message=" + q([]byte(st.Message()))
}

func check(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAILED: %v\n", err)
		os.Exit(1)
	}
}

func must[T any](value T, err error) T {
	check(err)
	return value
}

func sortedKeys(set map[string]struct{}) string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = q([]byte(k))
	}
	return strings.Join(parts, " ")
}

func main() {
	target := os.Getenv("GRPC_TARGET")
	if target == "" {
		target = "127.0.0.1:50051"
	}
	conn := must(grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials())))
	defer conn.Close()

	stringsClient := pb.NewStringsClient(conn)
	hashes := pb.NewHashesClient(conn)
	sortedSets := pb.NewSortedSetsClient(conn)
	scripting := pb.NewScriptingClient(conn)
	keys := pb.NewKeysClient(conn)
	pubsub := pb.NewPubSubClient(conn)
	streams := pb.NewStreamsClient(conn)

	// One context for the unary calls. Streams get their own below, because
	// cancelling a context is how a Go client cancels a call.
	ctx, cancelAll := context.WithTimeout(context.Background(), 2*callTimeout)
	defer cancelAll()

	eval := func(script string, keys [][]byte, args [][]byte) *pb.Value {
		resp := must(scripting.Eval(ctx, &pb.EvalRequest{Script: script, Keys: keys, Args: args}))
		return resp.GetResult()
	}

	// 00: a clean slate, so the scenario can be rerun against one server.
	result := eval("return redis.call('DEL', unpack(KEYS))", scenarioKeys, nil)
	emit("00 reset", "kind="+kindName(result))

	// 01-03: Set and Get, with a present, an absent, an empty and a binary value.
	set := must(stringsClient.Set(ctx, &pb.SetRequest{Key: []byte("m5:str"), Value: []byte("hello")}))
	emit("01 set", fmt.Sprintf("key=%s applied=%t", q([]byte("m5:str")), set.GetApplied()))
	get := must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:str")}))
	emit("02 get present", "value="+opt(get.Value))
	get = must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:missing")}))
	emit("03 get absent", "value="+opt(get.Value))
	must(stringsClient.Set(ctx, &pb.SetRequest{Key: []byte("m5:empty"), Value: []byte("")}))
	get = must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:empty")}))
	emit("04 get empty", "value="+opt(get.Value))
	must(stringsClient.Set(ctx, &pb.SetRequest{Key: []byte("m5:bin"), Value: []byte("\x00\xff\"hi\\\n")}))
	get = must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:bin")}))
	emit("05 get binary", "value="+opt(get.Value))

	// 06: IF_ABSENT on an existing key is not applied and leaves the value.
	set = must(stringsClient.Set(ctx, &pb.SetRequest{
		Key:       []byte("m5:str"),
		Value:     []byte("other"),
		Condition: pb.SetCondition_SET_CONDITION_IF_ABSENT,
	}))
	get = must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:str")}))
	emit("06 set if_absent", fmt.Sprintf("applied=%t value=%s", set.GetApplied(), opt(get.Value)))

	// 07: a TTL, as a google.protobuf.Duration.
	set = must(stringsClient.Set(ctx, &pb.SetRequest{
		Key:   []byte("m5:ttl"),
		Value: []byte("temp"),
		Ttl:   durationpb.New(60 * time.Second),
	}))
	ttl := eval(
		"local t = redis.call('PTTL', KEYS[1]) "+
			"if t > 50000 and t <= 60000 then return 1 else return 0 end",
		[][]byte{[]byte("m5:ttl")}, nil)
	emit("07 set ttl", fmt.Sprintf("applied=%t ttl_in_range=%s", set.GetApplied(), render(ttl)))

	// 08: Mget with a missing key in the middle.
	mget := must(stringsClient.Mget(ctx, &pb.MgetRequest{
		Keys: [][]byte{[]byte("m5:str"), []byte("m5:missing"), []byte("m5:ttl")},
	}))
	parts := []string{}
	for _, v := range mget.GetValues() {
		parts = append(parts, opt(v.Value))
	}
	emit("08 mget", strings.Join(parts, " "))

	// 09: Hgetall. Redis does not promise field order, so sort.
	eval("return redis.call('HSET', KEYS[1], 'b', '2', 'a', '1', 'c', '')",
		[][]byte{[]byte("m5:hash")}, nil)
	hgetall := must(hashes.Hgetall(ctx, &pb.HgetallRequest{Key: []byte("m5:hash")}))
	fields := hgetall.GetFields()
	sort.Slice(fields, func(i, j int) bool {
		return string(fields[i].GetField()) < string(fields[j].GetField())
	})
	parts = parts[:0]
	for _, f := range fields {
		parts = append(parts, q(f.GetField())+"="+q(f.GetValue()))
	}
	emit("09 hgetall", strings.Join(parts, " "))

	// 10-11: Zrange and ZrangeWithScores are two RPCs with two reply types.
	eval("return redis.call('ZADD', KEYS[1], '2.25', 'two', '1.5', 'one', '3', 'three')",
		[][]byte{[]byte("m5:zset")}, nil)
	zrange := must(sortedSets.Zrange(ctx, &pb.ZrangeRequest{Key: []byte("m5:zset"), Start: 0, Stop: -1}))
	parts = parts[:0]
	for _, m := range zrange.GetMembers() {
		parts = append(parts, q(m))
	}
	emit("10 zrange", strings.Join(parts, " "))
	scored := must(sortedSets.ZrangeWithScores(ctx, &pb.ZrangeWithScoresRequest{
		Key: []byte("m5:zset"), Start: -2, Stop: -1,
	}))
	parts = parts[:0]
	for _, m := range scored.GetMembers() {
		parts = append(parts, fmt.Sprintf("%s:%.3f", q(m.GetMember()), m.GetScore()))
	}
	emit("11 zrange_with_scores", strings.Join(parts, " "))

	// 12: Eval returning a nested dynamic Value.
	result = eval(
		"redis.setresp(3) "+
			"return {1, ARGV[1], {-3, 'four', {double = 2.5}}, {map = {k = 'v'}}, "+
			"true, redis.status_reply('FINE')}",
		nil, [][]byte{[]byte("two")})
	emit("12 eval nested", render(result))

	// 13: WRONGTYPE as a status code plus google.rpc.ErrorInfo.
	if _, err := stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:hash")}); err != nil {
		emit("13 wrongtype", describeError(err))
	} else {
		emit("13 wrongtype", "no error")
	}

	// 14: a unary call that exceeds its deadline. The script spins for far
	// longer than the 100 ms allowed.
	short, cancelShort := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err := scripting.Eval(short, &pb.EvalRequest{
		Script: "local i = 0 while i < tonumber(ARGV[1]) do i = i + 1 end return i",
		Args:   [][]byte{[]byte("5000000")},
	})
	cancelShort()
	if err != nil {
		emit("14 deadline unary", codeName(err))
	} else {
		emit("14 deadline unary", "no error")
	}

	// The abandoned script is still running in Redis. The next call queues
	// behind it and must get its own reply, not the script's.
	get = must(stringsClient.Get(ctx, &pb.GetRequest{Key: []byte("m5:str")}))
	emit("14 get after deadline", "value="+opt(get.Value))

	// 15: a deadline on a stream with nothing to deliver.
	quietCtx, cancelQuiet := context.WithTimeout(context.Background(), 500*time.Millisecond)
	quiet := must(pubsub.Subscribe(quietCtx, &pb.SubscribeRequest{Channels: [][]byte{[]byte("m5:quiet")}}))
	events := []string{}
	for {
		event, err := quiet.Recv()
		if errors.Is(err, io.EOF) {
			events = append(events, "end")
			break
		}
		if err != nil {
			events = append(events, codeName(err))
			break
		}
		switch event.GetEvent().(type) {
		case *pb.SubscribeResponse_Subscribed:
			events = append(events, "subscribed")
		case *pb.SubscribeResponse_Message:
			events = append(events, "message")
		}
	}
	cancelQuiet()
	emit("15 deadline stream", strings.Join(events, " "))

	// 16-17: Keys.Scan as a server stream. Small pages, so there are several.
	scanAll := func(req *pb.ScanRequest) string {
		stream := must(keys.Scan(ctx, req))
		found := map[string]struct{}{}
		for {
			page, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			check(err)
			for _, k := range page.GetKeys() {
				found[string(k)] = struct{}{}
			}
		}
		return sortedKeys(found)
	}
	emit("16 scan", scanAll(&pb.ScanRequest{Pattern: []byte("m5:*"), CountHint: proto.Uint64(2)}))
	emit("17 scan type_filter", scanAll(&pb.ScanRequest{Pattern: []byte("m5:*"), TypeFilter: proto.String("hash")}))

	// 18-21: Subscribe, Publish, then cancel the subscription.
	subCtx, cancelSub := context.WithTimeout(context.Background(), callTimeout)
	sub := must(pubsub.Subscribe(subCtx, &pb.SubscribeRequest{
		Channels: [][]byte{[]byte("m5:chan")},
		Patterns: [][]byte{[]byte("m5:ch*")},
	}))
	first := must(sub.Recv())
	if _, ok := first.GetEvent().(*pb.SubscribeResponse_Subscribed); !ok {
		check(fmt.Errorf("first event was %T", first.GetEvent()))
	}
	emit("18 subscribe", "event=subscribed")
	published := must(pubsub.Publish(ctx, &pb.PublishRequest{Channel: []byte("m5:chan"), Payload: []byte("ping")}))
	emit("19 publish", fmt.Sprintf("receivers=%d", published.GetReceivers()))
	lines := []string{}
	for i := 0; i < 2; i++ {
		event := must(sub.Recv())
		m := event.GetMessage()
		if m == nil {
			check(fmt.Errorf("expected a message, got %T", event.GetEvent()))
		}
		lines = append(lines, fmt.Sprintf("channel=%s payload=%s pattern=%s",
			q(m.GetChannel()), q(m.GetPayload()), opt(m.Pattern)))
	}
	sort.Strings(lines)
	for _, line := range lines {
		emit("20 message", line)
	}
	cancelSub()
	if _, err := sub.Recv(); errors.Is(err, io.EOF) {
		emit("21 cancel", "end")
	} else if err != nil {
		emit("21 cancel", codeName(err))
	} else {
		emit("21 cancel", "stream still open")
	}
	// The server unsubscribes by closing its Redis connection, slightly after
	// the cancel, so poll until nobody is listening.
	receivers := uint64(0)
	for i := 0; i < 100; i++ {
		late := must(pubsub.Publish(ctx, &pb.PublishRequest{Channel: []byte("m5:chan"), Payload: []byte("late")}))
		receivers = late.GetReceivers()
		if receivers == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	emit("22 publish after cancel", fmt.Sprintf("receivers=%d", receivers))

	// 23-29: Xadd, then Xreadgroup with explicit acks over a bidirectional
	// stream. Entry IDs are timestamps, so they are printed as id1, id2.
	result = eval("return redis.call('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')",
		[][]byte{[]byte("m5:stream")}, [][]byte{[]byte("m5-group")})
	names := map[string]string{}
	ids := []string{}
	for n := 1; n <= 2; n++ {
		added := must(streams.Xadd(ctx, &pb.XaddRequest{
			Key:    []byte("m5:stream"),
			Fields: []*pb.StreamField{{Field: []byte("n"), Value: []byte(strconv.Itoa(n))}},
		}))
		names[added.GetId()] = fmt.Sprintf("id%d", n)
		ids = append(ids, added.GetId())
	}
	emit("23 xadd", fmt.Sprintf("group=%s entries=%d", render(result), len(names)))

	name := func(id string) string {
		if n, ok := names[id]; ok {
			return n
		}
		return "?"
	}
	entryLine := func(d *pb.XreadgroupDelivery) string {
		e := d.GetEntry()
		fields := []string{}
		for _, f := range e.GetFields() {
			fields = append(fields, q(f.GetField())+"="+q(f.GetValue()))
		}
		return fmt.Sprintf("stream=%s id=%s %s redelivered=%t",
			q(e.GetStream()), name(e.GetId()), strings.Join(fields, " "), d.GetRedelivered())
	}
	ackedLine := func(a *pb.XreadgroupAcked) string {
		acked := []string{}
		for _, id := range a.GetIds() {
			acked = append(acked, name(id))
		}
		return fmt.Sprintf("stream=%s ids=%s acknowledged=%d",
			q(a.GetStream()), strings.Join(acked, ","), a.GetAcknowledged())
	}
	type consumer = grpc.BidiStreamingClient[pb.XreadgroupRequest, pb.XreadgroupResponse]
	openConsumer := func(group string) consumer {
		call := must(streams.Xreadgroup(ctx))
		check(call.Send(&pb.XreadgroupRequest{Action: &pb.XreadgroupRequest_Start{
			Start: &pb.XreadgroupStart{
				Group:    []byte(group),
				Consumer: []byte("m5-consumer"),
				Streams:  [][]byte{[]byte("m5:stream")},
			},
		}}))
		return call
	}
	ack := func(call consumer, id string) {
		check(call.Send(&pb.XreadgroupRequest{Action: &pb.XreadgroupRequest_Ack{
			Ack: &pb.XreadgroupAck{Stream: []byte("m5:stream"), Ids: []string{id}},
		}}))
	}
	delivery := func(call consumer) *pb.XreadgroupDelivery {
		d := must(call.Recv()).GetDelivery()
		if d == nil {
			check(errors.New("expected a delivery"))
		}
		return d
	}
	acked := func(call consumer) *pb.XreadgroupAcked {
		a := must(call.Recv()).GetAcked()
		if a == nil {
			check(errors.New("expected an acked event"))
		}
		return a
	}
	finish := func(call consumer) string {
		check(call.CloseSend())
		_, err := call.Recv()
		if errors.Is(err, io.EOF) {
			// io.EOF is how grpc-go spells "the call ended with OK".
			return codeName(nil)
		}
		if err != nil {
			return codeName(err)
		}
		return "unexpected event"
	}

	// First call: two new entries, acknowledge only the first.
	call := openConsumer("m5-group")
	for i := 0; i < 2; i++ {
		emit("24 xreadgroup delivery", entryLine(delivery(call)))
	}
	ack(call, ids[0])
	emit("25 xreadgroup acked", ackedLine(acked(call)))
	emit("26 xreadgroup close", finish(call))

	// Second call, same consumer name: the unacknowledged entry comes back.
	call = openConsumer("m5-group")
	emit("27 xreadgroup redelivery", entryLine(delivery(call)))
	ack(call, ids[1])
	emit("28 xreadgroup acked", ackedLine(acked(call)))
	ack(call, ids[1])
	emit("28 xreadgroup acked again", ackedLine(acked(call)))
	emit("29 xreadgroup close", finish(call))

	// 30: an error on a stream. The group does not exist.
	call = openConsumer("m5-nogroup")
	if _, err := call.Recv(); err != nil {
		emit("30 xreadgroup nogroup", describeError(err))
	} else {
		emit("30 xreadgroup nogroup", "no error")
	}

	emit("31 done", "ok")
}
