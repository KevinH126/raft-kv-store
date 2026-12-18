# Raft Key-Value Store

A replicated key-value store written in Go for Rutgers CS417. Raft provides leader election and majority-based log replication. All client operations, including reads, go through the replicated log. Servers persist their logs and periodically checkpoint state for recovery. The client retries requests with the same request ID, so replicas apply a retried write at most once.

## Run locally

Requires Go 1.22 or later and uses only the standard library. From the repository root, build the program and start three replicas in PowerShell.

```powershell
$runDir = Join-Path $env:TEMP ("raft-kv-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $runDir | Out-Null
$exe = Join-Path $runDir "raft-kv.exe"
go build -o $exe .

$addresses = 1..3 | ForEach-Object { "127.0.0.1:900$_" }
$peers = $addresses -join ","
$servers = for ($i = 0; $i -lt $addresses.Count; $i++) {
    $dataDir = Join-Path $runDir "replica-$i"
    $serverArgs = "-mode kvserver -addr $($addresses[$i]) -me $i -peers $peers -data `"$dataDir`""
    Start-Process -FilePath $exe -ArgumentList $serverArgs -PassThru -WindowStyle Hidden
}
```

In the same shell, write a value, append to it, and read it back.

```powershell
& $exe -mode clerk -peers $peers -op put -key greeting -val hello
& $exe -mode clerk -peers $peers -op append -key greeting -val " world" # Prints hello
& $exe -mode clerk -peers $peers -op get -key greeting                 # Prints hello world
Stop-Process -InputObject $servers
```

The client RPC types in `sealed.go` come from the CS417 starter code. The replication protocol follows [the Raft paper](https://raft.github.io/raft.pdf).
