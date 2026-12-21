New-Item -ItemType Directory -Force logs | Out-Null
function Save($name, $cmd) { "### $cmd" | Out-File "logs/$name.txt" -Encoding utf8; Invoke-Expression $cmd | Out-File "logs/$name.txt" -Append -Encoding utf8 }
Save "01_nodes"      "kubectl get nodes -o wide"
Save "01_node_desc"  "kubectl describe node minikube"
Save "02_storage"    "kubectl -n storage get pods,pvc,svc -o wide"
Save "02_rustfs_log" "kubectl -n storage logs deploy/rustfs --tail=100"
Save "04_oom"        "kubectl -n lab5 describe pod -l job-name=mr-oom"
Save "04_oom_log"    "kubectl -n lab5 logs -l job-name=mr-oom --tail=100"
Save "05_map_pods"   "kubectl -n lab5 get pods -l job-name=mr-map -o wide"
Save "05_map_desc"   "kubectl -n lab5 describe job mr-map"
Save "05_reduce_log" "kubectl -n lab5 logs job/mr-reduce"
Save "09_all_pods"   "kubectl get pods -A -o wide"
Save "09_events"     "kubectl get events -A --sort-by=.lastTimestamp"
Save "09_top"        "kubectl top pods -A"
foreach ($p in (kubectl -n lab5 get pods -l job-name=mr-map -o name)) {
  $n = $p.Split("/")[1]
  kubectl -n lab5 logs $p | Out-File "logs/map_$n.txt" -Encoding utf8
}
Write-Host "журналы в logs/"