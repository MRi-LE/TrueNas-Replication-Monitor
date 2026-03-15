# TrueNas-Replication-Monitor
TrueNas CLI- based Replication Monitor/Dashboard ( vibe coded ) 

A terminal dashboard for monitoring a currently running TrueNAS replication task.

It shows:

- current replication job ID and state
- start time and elapsed runtime
- current dataset / snapshot being sent
- overall transfer progress
- current dataset progress
- estimated average throughput
- replication task metadata such as target, source count, retention, transport, and direction



## Features

- Connects to TrueNAS using an **API key**
- Uses the **WebSocket API**
- Automatically reconnects if the connection drops
- Displays a compact terminal dashboard with box drawing characters
- Avoids hardcoding private environment details in the code
- Handles missing or partial API fields defensively


## What the dashboard shows

```text

┌──────────────────────────────────────────────────────────────────────────────┐
│ REPLICATION DASHBOARD                                                        │
├────────────────────────┬─────────────────────────────────────────────────────┤
│ Job ID                 │ 109 (RUNNING)                                       │
│ Started                │ 2026-03-15 09:51:02 (elapsed 42m 55s)               │
│ Progress               │ Sending 4 of 8: WD16TB/Filme                        │
│ Snapshot               │ auto-2026-03-11_00-00                               │
│ Overall total          │ 6.31 TiB                                            │
│ Overall sent           │ 4.03 TiB                                            │
│ Overall %              │ 38.0%                                               │
│ Current total          │ 2.32 TiB                                            │
│ Current sent           │ 257.98 GiB                                          │
│ Current %              │ 10.9%                                               │
│ Throughput             │ 97.60 MiB/s                                         │
├────────────────────────┬─────────────────────────────────────────────────────┤
│ Task ID                │ 4                                                   │
│ Task name              │ WD16TB/Archiv,...,WD16TB/Fotos - WD16TB             │
│ Target                 │ 10.2.2.1 -> WD16TB                                  │
│ Source count           │ 6 (Archiv, Ebooks, Music, Film, ..)                 │
│ Recursive              │ True                                                │
│ Readonly               │ SET                                                 │
│ Retention              │ SOURCE                                              │
│ Direction              │ PUSH                                                │
│ Transport              │ SSH                                                 │
│ Exclude                │ -                                                   │
└────────────────────────┴─────────────────────────────────────────────────────┘

```
## Requirements

- Python 3.10+
- pip install websocket-client
