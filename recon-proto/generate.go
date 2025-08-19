package proto

//go:generate protoc --proto_path=. --go_opt=module=recon --go_out=.. --go-grpc_opt=module=recon --go-grpc_out=.. metrics.proto
