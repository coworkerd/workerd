@0xedf4f7040f8f2d17;
using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("workerd::threaded::test");

interface BoundaryEcho {
  echo @0 (sequence :UInt32) -> (sequence :UInt32);
}
