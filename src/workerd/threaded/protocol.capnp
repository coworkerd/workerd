@0xd1a2c8be79534f61;
using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("workerd::threaded::rpc");
using Worker = import "/workerd/io/worker-interface.capnp";

# The native loopback's resolved channels. The node copies the enclosing props
# without decoding JavaScript values or taking ownership of their implementation.
struct Channel {
  union {
    service @0 :Worker.WorkerdBootstrap;
    actorClass @1 :Text;
  }
}

using Props = import "/workerd/io/frankenvalue.capnp".Frankenvalue;

# Private node transport for hibernatable sockets. The socket ID names the
# original upgrade. The authority changes when the object opens on a new home.
struct ThreadedSocketAuthority @0xab062bc88f9558c5 {
  socketId @0 :Text;
  invocationId @1 :Text;
  dataEpoch @2 :UInt64;
  shardEpoch @3 :UInt64;
  generation @4 :UInt64;
}

struct ThreadedSocketFrame @0xba48661ff14acb08 {
  union {
    text @0 :Text;
    binary @1 :Data;
    close :group {
      code @2 :UInt16;
      reason @3 :Text;
    }
  }
}

struct ThreadedSocketSnapshot @0x9e4cd226c6cf0c04 {
  authority @0 :ThreadedSocketAuthority;
  lastFrame @1 :UInt64;
  tags @2 :List(Text);
  hasAttachment @3 :Bool;
  attachment @4 :Data;
  autoResponseUnixMs @5 :UInt64;
  closedOutgoing @6 :Bool;
  autoResponseEnabled @7 :Bool;
  autoRequest @8 :Text;
  autoResponse @9 :Text;
  facetId @10 :UInt32;
}

const threadedSocketFacetMaxWords :UInt32 = 8192;  # 64 KiB
const threadedSocketTreeMaxWords :UInt32 = 131072;  # 1 MiB

struct ThreadedSocketFacet @0xdcd0f9f40ff655bf {
  id @0 :UInt32;
  parent @1 :UInt32;
  name @2 :Text;
  className @3 :Text;
  actorId @4 :Text;
  namespaceId @5 :Text;  # Empty for a string actor ID.
  hasActorName @6 :Bool;
  actorName @7 :Text;
  props @8 :Props;
}

# Resolved local Fetchers in a facet's props. Rebind them to the new event
# instead of exporting capabilities that depend on the retired home.
struct ThreadedSocketPropChannel {
  channel @0 :UInt32;
  hasObject @1 :Bool;
  objectId @2 :Text;
  props @3 :Props;
  actorName @4 :Text;
}

struct ThreadedSocketOpen @0x807618c69c531b73 {
  namespaceId @0 :Text;
  objectId @1 :Text;
  invocationId @2 :Text;
  dataEpoch @3 :UInt64;
  shardEpoch @4 :UInt64;
  generation @5 :UInt64;
  walOpenId @6 :UInt64;
}

interface ThreadedSocketControl @0xdc432f018090bcc4 {
  send @0 (authority :ThreadedSocketAuthority, frame :ThreadedSocketFrame) -> () $Cxx.allowCancellation;
  setAutoResponse @1 (authority :ThreadedSocketAuthority, enabled :Bool, request :Text, response :Text) -> (accepted :Bool);
  park @2 (open :ThreadedSocketOpen, sockets :List(ThreadedSocketSnapshot), attempt :UInt64,
      facets :List(ThreadedSocketFacet), rootName :Text)
      -> (accepted :Bool) $Cxx.allowCancellation;
  adopt @3 (open :ThreadedSocketOpen, attempt :UInt64, resolveOnly :Bool)
      -> (sockets :List(ThreadedSocketSnapshot), accepted :Bool, facets :List(ThreadedSocketFacet), rootName :Text)
      $Cxx.allowCancellation;
  resolvePark @4 (open :ThreadedSocketOpen, attempt :UInt64) -> (accepted :Bool);
  closeAborted @5 (open :ThreadedSocketOpen, socketIds :List(Text)) -> () $Cxx.allowCancellation;
}

interface Bootstrap @0xa0c731b2df279451 extends(Worker.WorkerdBootstrap) {
  startNativeEvent @0 (cfBlobJson :Text, coworkerdProps :Props, budgetLifetime :Capability,
                       budgetTicket :UInt64, lease :NativeLeaseControl)
      -> (dispatcher :Worker.EventDispatcher, budgetAccepted :Bool);
  socketControl @1 () -> (control :ThreadedSocketControl);
  # Negotiated through the local execution installation. Eligibility is not
  # a grant. The node still admits the operation against the current parent.
  objectGet @2 (cfBlobJson :Text, request :ShortHttpRequest)
      -> (reply :ShortHttpReply) $Cxx.allowCancellation;
  objectSession @3 (cfBlobJson :Text)
      -> (topLevel :Worker.JsRpcTarget, session :Worker.JsRpcSession) $Cxx.allowCancellation;
}

interface NativeLeaseControl @0xbbb54ed58665162a $Cxx.allowCancellation {
  whenEnded @0 () -> ();

  # Optional on the private ordinary execution link. The HTTP call can end
  # after a positive receipt. Dropping the owner cancels the endpoint. An
  # accepted handshake alone never reports the Worker result.
  adoptWebSocket @1 (owner :SocketOwner) -> (accepted :Bool);
  finishWebSocket @2 (end :SocketEnd) -> ();
  interface SocketOwner @0xc2d4e975dc4a1275 {}
  enum SocketEnd @0xebaf83cf566073ac {
    completed @0;
    disconnected @1;
    failed @2;
  }
}

# Private RPC between a node loop and a registered execution owner. An
# endpoint identifies an already authenticated handoff. An echo is a fence and
# cannot authenticate an endpoint by itself.
struct NativeExecutionEndpoint @0xea59bc24874e1293 {
  nodeOwner @0 :UInt64;
  nodeIncarnation @1 :Text;
  processGeneration @2 :UInt64;
  executionOwner @3 :UInt64;
  executionIncarnation @4 :UInt64;
  sessionIncarnation @5 :UInt64;
  # Only meaningful in the binary A registration receipt. Excluded from
  # endpoint identity. An older peer or a cold copy leaves this at zero.
  registrationResident @6 :UInt64;
}

# One bounded JSON line follows the private generation socket's 'S' preface.
# The node supplies its owner and incarnation and states the expected process
# generation. The process confirms that generation and assigns the selected
# execution owner, owner incarnation and session incarnation.
# Registration accepts with A (or H for reuse), refuses with U followed by
# one NativeRegistrationUnavailableCause ordinal, or refuses with L followed
# by one NativeResource ordinal. U proves that no execution was claimed,
# regardless of whether the node recognizes the cause.
# Version 11 pairs the node pressure page with its execution owners.
const nativeExecutionSessionProtocol :UInt16 = 11;
# A zero length prefix on the inherited parent socket starts generation drain.
const nativeExecutionDrainControl :UInt64 = 0;
# A prefix of one says that the next message on that socket, with its own
# length prefix, is a NativeTenantGone. No message has a length of one.
const nativeTenantGoneControl :UInt64 = 1;

struct NativeExecutionRegistration @0xa2c9d9ce837cae8d {
  processIdentity @0 :Text;
  endpoint @1 :NativeExecutionEndpoint;
  union {
    ordinaryRoute @2 :Text;
    durableRouteJson @3 :Text;
  }
  protocol @4 :UInt16;
  reuseRegisteredSession @5 :Bool;
  excludedOrdinaryOwner @6 :UInt64;
  excludedOrdinaryIncarnation @7 :UInt64;
  # An optional second stream for a confirmed ordinary session. The full
  # endpoint must match. This never selects a copy or opens an invocation.
  residentHttp @8 :UInt64;
}

enum NativeRegistrationUnavailableCause @0xcad9e210a517fd41 {
  unspecified @0;
  copyHandoffTimeout @1;
  copyLoadTimeout @2;
  startup @3;
  loopStart @4;
  memorySampleUnavailable @5;
  generationDraining @6;
}

struct NativeExecutionAttempt @0xc86eefa95bc791bd {
  endpoint @0 :NativeExecutionEndpoint;
  invocationId @1 :Text;
  # Assigned in wire submission order. A sequence need only exceed the previous one.
  sequence @2 :UInt64;
}

# A flat message prefixed by its byte length on the durable parent socket.
# The generation ledger owns the budget ticket until the attempt settles.
struct NativeSqlCancel @0xe8d89d3b707a700f {
  attempt @0 :NativeExecutionAttempt;
  budgetTicket @1 :UInt64;
}

# The node deleted this tenant. Its copies leave the process: none is given
# to a new call, and every call that runs in one ends within the owner
# handoff limit. A tenant id is never used again. Durable homes ignore the
# message; the node closes their trees through the data channel.
struct NativeTenantGone @0xc4f1e07a9b3d5286 {
  tenant @0 :Text;
}

enum NativeExecutionRefusal @0xb92212efddbf25e7 {
  unspecified @0;
  unavailable @1;
  capacity @2;
  leaseExpired @3;
  storageCloseUnconfirmed @4;
  fenced @5;
  retiring @6;
  loadPackageUnavailable @7;
  loadEvaluationFailed @8;
  loadLimitExceeded @9;
  walUnavailable @10;
  invalidDurableRoute @11;
}

enum NativeResourceOwner @0xf317e35d1873ab17 {
  unspecified @0;
  node @1;
  process @2;
  copy @3;
  home @4;
  mailbox @5;
}

enum NativeResource @0xb0015c042e8fab25 {
  unspecified @0;
  memory @1;
  descriptors @2;
  threads @3;
  addressSpace @4;
  envelope @5;
  walEntries @6;
  residentObjects @7;
}

struct PeerHeader {
  name @0 :Text;
  value @1 :Text;
}

struct ShortHttpRequest {
  url @0 :Text;
  headers @1 :List(PeerHeader);
}


struct ShortHttpValue {
  status @0 :UInt16;
  statusText @1 :Text;
  headers @2 :List(PeerHeader);
  body @3 :Data;
}

struct ShortHttpReply {
  union {
    value @0 :ShortHttpValue;
    stream @1 :import "/capnp/compat/http-over-capnp.capnp".HttpService;
  }
}

# A bounded first operation, never a lease or a reference to a prior event.
# Results that require an external pusher wait for the original caller.
struct NativeObjectAction @0xc4e220ca15d778e9 {
  union {
    get @0 :ShortHttpRequest;
    method @1 :Worker.JsRpcTarget.CallParams;
  }
  # Optional on inline methods. The node can supply the empty error target
  # for this exact object's primitive results. Omitted by legacy senders.
  primitiveOwner @2 :Text;
}

struct NativeExecutionOpenResult @0x869a06fd588662bc {
  attempt @0 :NativeExecutionAttempt;
  union {
    unset @1 :Void;
    prepared :group {
      dispatcher @2 :Worker.EventDispatcher;
      budgetAccepted @3 :Bool;
      # Nonzero only for a loaded ordinary Worker or tenant object. This hint is
      # scoped to the authenticated session, its exact route and live copy.
      # Zero (including an older peer) requires the full descriptor.
      residentInstance @7 :UInt64;
      # A typed Open returns exactly one endpoint. Old peers return dispatcher.
      http @8 :import "/capnp/compat/http-over-capnp.capnp".HttpService;
      # Both ends of this socket offer can deliver a complete message directly.
      directMessages @9 :Bool;
      # A resident instance alone does not authorize the extra data stream.
      residentHttpReady @10 :Bool;
      # Only this exact authenticated session and resident root install
      # a nonzero receiver. A deliver response returns the running result,
      # not a dispatcher or permission to execute a second operation.
      objectTree @11 :UInt64;
      method @12 :Worker.JsRpcTarget;
      session @13 :Worker.JsRpcSession;
      inlineJsValues @14 :Bool;
      # Only for a negotiated deliver(GET). A complete value replaces http.
      # The response is final for this operation, including a zero-byte body.
      httpValue @15 :ShortHttpValue;
      # A negotiated method can return its single completed value instead
      # of method. Only an opted-in primitive may omit both the result
      # pipeline and the session. All other results keep both live.
      methodValue @16 :Worker.JsRpcTarget.CallResults;
      # Only a completed GET or a primitive without exported capabilities
      # may confirm its attempt, background work and local budget are done.
      # The normal budget return still travels on its original channel.
      settled @17 :Bool = false;
    }
    refused :group {
      reason @4 :NativeExecutionRefusal;
      resource @5 :NativeResource;
      owner @6 :NativeResourceOwner;
    }
  }
}

enum NativeExecutionCancelDisposition @0xc8296a02fbbbe34e {
  unknown @0;
  beforeExecution @1;
  executed @2;
}

interface NativeExecutionSession @0xab2cb2ee744535f9 {
  # Prepared grants an endpoint. It is neither proof of execution nor proof
  # that the attempt can be replayed. A refusal is legal only after the owner
  # fences this attempt before execution. A dropped reply supplies no proof.
  # ordinaryReselected suppresses optional balancing after the node's one
  # authenticated FENCED reselection; it never suppresses owner validity checks.
  open @0 (attempt :NativeExecutionAttempt, cfBlobJson :Text, coworkerdProps :Props,
           budgetLifetime :Capability, budgetTicket :UInt64, lease :NativeLeaseControl,
           ordinaryCpuHeadroom :Bool, ordinaryReselected :Bool, residentInstance :UInt64,
           # Optional one-shot offer for this attempt. Only startWebSocket
           # is implemented. No dispatch, JS RPC, or replay through this path.
           socketUpgrade :import "/capnp/compat/http-over-capnp.capnp".HttpService.ClientRequestContext,
           # Public ordinary HTTP only. The sender owns lease expiry and uses
           # cancel(attempt) through drain. The receiver may return http without
           # a dispatcher or a reverse whenEnded call. A missing flag retains
           # both legacy behaviours. No handler runs until the HTTP request.
           ingressHttp :Bool,
           # The ordinary HTTP callback accepts NativeHttpReply for fixed bodies.
           fixedResponse :Bool,
           # Only the authenticated, one-shot socketUpgrade route.
           directMessages :Bool,
           # The reply accepts a fixed response and body in a single call.
           directResponse :Bool,
           # Allow this warm, public HTTP Open to install a local GET plan.
           installResidentHttp :Bool, directObjectBindings :Bool)
      -> (result :NativeExecutionOpenResult) $Cxx.allowCancellation;
  # An absent or expired attempt record supplies no proof of non-execution.
  cancel @1 (attempt :NativeExecutionAttempt)
      -> (attempt :NativeExecutionAttempt, disposition :NativeExecutionCancelDisposition);
  # Installed once per session. The child calls the observer after fencing opens.
  # The response confirms that the observer acknowledged the notification.
  observeDrain @2 (observer :NativeExecutionDrainObserver) -> () $Cxx.allowCancellation;
  # A zero objectTree in an open receipt means no support. Never probe by
  # executing an operation. Only an authenticated pre-entry refusal permits
  # reselection. The same attempt sequence, budget and cancellation apply.
  deliver @3 (attempt :NativeExecutionAttempt, cfBlobJson :Text, budgetTicket :UInt64,
              residentInstance :UInt64, objectTree :UInt64, action :NativeObjectAction,
              inlineGet :Bool = false, inlineMethod :Bool = false)
      -> (result :NativeExecutionOpenResult) $Cxx.allowCancellation;
}

interface NativeExecutionDrainObserver @0xdbb3f96b35a336ee {
  draining @0 (endpoint :NativeExecutionEndpoint) -> ();
}

# These capabilities are exchanged only on the authenticated native execution hop.
interface NativeWebSocket @0xcb9b494aff84a76f extends (import "/capnp/compat/http-over-capnp.capnp".WebSocket) {
  # A complete message fitting one fragment may travel on the open itself.
  # Only a positive receipt confirms delivery. An old receiver ignores complete
  # and returns the body for this same sequence. Never replay a lost receipt.
  startMessage @0 (sequence :UInt64, text :Bool, bytes :UInt32, complete :Data)
      -> (body :import "/capnp/compat/byte-stream.capnp".ByteStream, receipt :NativeMessageReceipt,
          delivered :Bool);
  # For negotiated whole messages of at most one fragment. One in flight
  # per direction. Return means consumed. No receipt or stream is exported.
  deliver @1 (sequence :UInt64, text :Bool, data :Data) -> ();
  # A regular call can interrupt an awaiting deliver on this endpoint.
  cancelDelivery @2 (sequence :UInt64) -> ();
}

interface NativeMessageReceipt @0xb368f1a846b7cbd9 {
  abort @0 ();
}

# Only when fixedResponse was offered. Headers are delivered immediately.
# The body can arrive in several acknowledged writes. The final write also
# ends the downstream body. Cancellation travels independently of that write.
interface NativeHttpReply @0xce34467e8e3b31a1 extends (import "/capnp/compat/http-over-capnp.capnp".HttpService.ClientRequestContext) {
  startFixed @0 (response :import "/capnp/compat/http-over-capnp.capnp".HttpResponse)
      -> (receipt :NativeMessageReceipt);
  writeFixed @1 (bytes :Data) -> () $Cxx.allowCancellation;
  # No body handle or separate receipt for a complete, immediately available
  # response. Only one response per HTTP callback. Cancel only that response.
  deliverFixed @2 (response :import "/capnp/compat/http-over-capnp.capnp".HttpResponse, bytes :Data) -> ();
  cancelFixed @3 () -> ();
}

interface NativeBodyStream @0xc7a29de2a4807355 extends (import "/capnp/compat/byte-stream.capnp".ByteStream) {
  # Cancellation must use a separate capability so it can reach an awaiting writer.
  getReceipt @0 () -> (receipt :NativeMessageReceipt);
  # Acknowledge after the receiving body consumes this fragment. The sender
  # can then release the charge while the rest of the body remains open.
  writeChunk @1 (bytes :Data) -> ();
}

struct NativePackedValue @0xe6bc08ecaeca0037 {
  bytes @0 :UInt32;
  capabilities @1 :UInt32;
  source @2 :NativeValueSource;
  # For a negotiated small value only. Its typed payload and at most one
  # capability cross the same membrane as the streamed representation.
  # Holding this message retains the sender's bounded write credit.
  inlineValue @3 :AnyPointer;
  inlineCredit @4 :Capability;
  # A request advertises reply support independently of its own encoding.
  acceptInline @5 :Bool;
}

interface NativeValueSource @0xeff3d748065a3fc0 {
  send @0 (output :import "/capnp/compat/byte-stream.capnp".ByteStream,
           capabilities :NativeCapabilitySink, receipt :NativeMessageReceipt) -> () $Cxx.allowCancellation;
}

interface NativeCapabilitySink @0x92c76d1e7c5c3f17 {
  # At most one of these small, acknowledged messages is outstanding per value.
  put @0 (index :UInt32, present :Bool, value :Capability) -> () $Cxx.allowCancellation;
}

interface NativeJsTarget @0x9d28f77ac49ac690 {
  call @0 (params :NativePackedValue) -> (result :NativePackedValue, pipeline :Capability)
      $Cxx.allowCancellation;
}
