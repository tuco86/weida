// One program over every target of the package, linked against the one
// archive libweida_full.a: check.sh runs it, and checks that it carries each
// library's machinery once and links no weida dynamic library. Each target
// adds a part, a file `<P>Part.swift` here with `func <p>Part() async throws
// -> String` that exercises the target in-process and returns its library's
// version, and a line in `parts`; every version must be weida's.

import Foundation
import Weida

let parts: [(name: String, run: () async throws -> String)] = [
    ("weida", weidaPart),
    ("mqtt", mqttPart),
    ("nats", natsPart),
    ("amqp", amqpPart),
    ("nng", nngPart),
    ("zmq", zmqPart),
    ("http", httpPart),
]

var failed = false
for part in parts {
    let version = try await part.run()
    print("\(part.name) \(version)")
    if version != Weida.version {
        print("\(part.name): version \(version) is not weida's \(Weida.version)")
        failed = true
    }
}
if failed {
    exit(1)
}
