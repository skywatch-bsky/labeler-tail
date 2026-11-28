# Relay wire fixtures

Generated on 2026-11-28 from https://github.com/skywatch-bsky/labeler-relay at revision `2fa92f5afd6294e2a611d1d46beba8b7f06cb221` (module `github.com/scarndp/labeler-relay`).

The generator ran in a separate checkout at `/tmp/label-consumer-relay-fixtures`, using that checkout's own go.mod/go.sum and Indigo dependency. No relay module dependency was added to the label consumer. The source below was placed at `cmd/consumer-fixtures/main.go` in that checkout so it could call the actual upstream internal frame writer. Run from the pinned checkout with:

```sh
go run ./cmd/consumer-fixtures /absolute/path/to/label-consumer/internal/relay/testdata
```

Cross-checked `api/community/cbor_gen.go` and `internal/server/frames.go` before generation: frames concatenate header and body CBOR objects; error headers omit `t`; body keys use canonical ordering upstream. Our decoder must accept map fields in either canonical or struct order. `service.bin` contains a nested `record` map before `collection`, proving unknown-value skipping does not lose the following field.

- `labels.bin`: relay sequence 42, upstream sequence 17; positive label with expiration and negative label.
- `labels-empty.bin`: relay sequence 43, upstream sequence 18; empty array.
- `service.bin`: sequence 44; update with collection and nested raw record.
- `info.bin` / `info-no-message.bin`: OutdatedCursor with present / absent message.
- `error.bin`: op -1, FutureCursor error.

## Generator source

```go
package main

import (
 "bytes"
 "fmt"
 "io"
 "os"
 "path/filepath"

 atproto "github.com/bluesky-social/indigo/api/atproto"
 "github.com/scarndp/labeler-relay/api/community"
 "github.com/scarndp/labeler-relay/internal/server"
)

func main() {
 dir := os.Args[1]
 if err:=os.MkdirAll(dir,0755);err!=nil{panic(err)}
 exp:="2027-01-01T00:00:00Z"; neg:=true; msg:="cursor predates retained history"
 labels:=&community.LabelerSyncSubscribeLabelers_Labels{Seq:42,Src:"did:plc:fixture",UpstreamSeq:17,Labels:[]*atproto.LabelDefs_Label{
 {Src:"did:plc:fixture",Uri:"at://did:plc:subject/app.bsky.feed.post/one",Val:"spam",Cts:"2026-11-28T00:00:00Z",Exp:&exp},
 {Src:"did:plc:fixture",Uri:"did:plc:subject",Val:"spam",Cts:"2026-11-28T00:01:00Z",Neg:&neg},
 }}
 bodies:=[]struct{name,kind string;body interface{MarshalCBOR(io.Writer)error}}{
 {"labels","#labels",labels},
 {"labels-empty","#labels",&community.LabelerSyncSubscribeLabelers_Labels{Seq:43,Src:"did:plc:fixture",UpstreamSeq:18,Labels:[]*atproto.LabelDefs_Label{}}},
 {"service","#service",&community.LabelerSyncSubscribeLabelers_Service{Seq:44,Src:"did:plc:fixture",Op:"update",Collection:"app.bsky.labeler.service",Record:&community.RawRecord{CBOR:[]byte{0xa1,0x66,'n','e','s','t','e','d',0x82,0x01,0xa1,0x61,'x',0xf5}}}},
 {"info","#info",&community.LabelerSyncSubscribeLabelers_Info{Name:"OutdatedCursor",Message:&msg}},
 {"info-no-message","#info",&community.LabelerSyncSubscribeLabelers_Info{Name:"OutdatedCursor"}},
 }
 for _,item:=range bodies{var body,frame bytes.Buffer;if err:=item.body.MarshalCBOR(&body);err!=nil{panic(err)};if err:=server.WriteMessage(&frame,item.kind,body.Bytes());err!=nil{panic(err)};if err:=os.WriteFile(filepath.Join(dir,item.name+".bin"),frame.Bytes(),0644);err!=nil{panic(err)}}
 var frame bytes.Buffer
 if err:=server.WriteError(&frame,"FutureCursor","cursor is ahead of relay head");err!=nil{panic(err)}
 if err:=os.WriteFile(filepath.Join(dir,"error.bin"),frame.Bytes(),0644);err!=nil{panic(err)}
 fmt.Println("generated six independent upstream frames")
}
```
