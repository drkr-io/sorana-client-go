module drkr.io/sorana-client-go

go 1.26.0

require (
	drkr.io/sorana/api v0.0.0
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

// The drkr.io vanity import paths are not served yet: build against a
// checkout of the engine repository next to this one. See README.md.
replace drkr.io/sorana/api => ../sorana/api
