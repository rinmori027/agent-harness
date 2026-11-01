// Post-run exact-owner cleanup only. No model, tool or agent/session resume.
package main

import (
 "context"
 "encoding/json"
 "fmt"
 "os"
 "path/filepath"
 "reflect"
 "time"
 "github.com/secacy/agent-harness/internal/execution"
 "github.com/secacy/agent-harness/internal/writer"
)

func main() { if err:=run();err!=nil {fmt.Fprintln(os.Stderr,err);os.Exit(1)} }
func run() error {
 if len(os.Args)!=2 {return fmt.Errorf("one stopped host root required")}
 root,err:=filepath.Abs(os.Args[1]);if err!=nil{return err}
 outer,err:=writer.Open(root);if err!=nil{return err};defer outer.Close()
 inner,err:=writer.Open(filepath.Join(root,"session"));if err!=nil{return err};defer inner.Close()
 data,err:=os.ReadFile(filepath.Join(root,"host.json"));if err!=nil{return err}
 var host struct {Backend execution.Info `json:"backend"`; Resources execution.ResourceRegistry `json:"resources"`;Request struct {Workspace string `json:"workspace"`;Roots map[string]string `json:"read_only_roots"`} `json:"request"`}
 if err=json.Unmarshal(data,&host);err!=nil{return err}
 if host.Backend.Kind!=execution.KindDocker{return fmt.Errorf("expected Docker host")}
 entries,err:=execution.ReadResources(root,host.Resources);if err!=nil{return err}
 expected:=map[string]bool{host.Request.Workspace:true};for _,p:=range host.Request.Roots{expected[p]=true}
 for _,e:=range entries {
  if err=execution.ValidateResourceEntry(e,host.Resources);err!=nil{return err}
  i:=e.Intent;o:=i.Owner
  if o.TargetID!="session"||o.RunID!="session-tools"||o.RunDirectory!="targets/session/runs/session-tools"||i.Image!=host.Backend.Image||len(i.Mounts)!=len(expected){return fmt.Errorf("owner/image/mount count mismatch")}
  actual:=map[string]bool{};for _,m:=range i.Mounts{if !m.ReadOnly||m.Destination!="/workspace/"+filepath.Base(m.Source){return fmt.Errorf("mount mismatch")};actual[m.Source]=true}
  if !reflect.DeepEqual(actual,expected){return fmt.Errorf("unexpected mounted root")}
 }
 ctx,cancel:=context.WithTimeout(context.Background(),45*time.Second);defer cancel()
 backend,err:=execution.NewDocker(ctx,execution.DockerConfig{Image:host.Backend.Image,CPUs:host.Backend.CPUs,MemoryBytes:host.Backend.MemoryBytes,Pids:host.Backend.Pids});if err!=nil{return err}
 before,beforeErr:=backend.ReconcileResources(ctx,root,host.Resources,false)
 encoder:=json.NewEncoder(os.Stdout);encoder.Encode(map[string]any{"stage":"before","report":before,"error":fmt.Sprint(beforeErr),"at":time.Now().UTC()})
 if beforeErr!=nil {
  cleaned,err:=backend.ReconcileResources(ctx,root,host.Resources,true);encoder.Encode(map[string]any{"stage":"exact_owner_cleanup","report":cleaned,"error":fmt.Sprint(err),"at":time.Now().UTC()});if err!=nil{return err}
 }
 after,err:=backend.ReconcileResources(ctx,root,host.Resources,false);encoder.Encode(map[string]any{"stage":"after","report":after,"error":fmt.Sprint(err),"at":time.Now().UTC()});return err
}
