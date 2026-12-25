# Live demo

A small shop page, the whole pipeline behind it, and a dashboard that moves. The
page and the dashboard are in French.

```mermaid
flowchart LR
    shop[Shop page] -- order event --> kafka[(Kafka)] --> stream[Spark streaming]
    shop -- drop a batch --> airflow[Airflow] --> batch[Spark batch]
    stream --> tables[(Delta tables: Bronze, Silver, Gold)]
    batch --> tables
    tables --> trino[Trino] --> metabase[Metabase]
    tables -. where is my order? .-> shop
```

![Business tab of the dashboard](images/sales.png)

## Start and stop

```bash
scripts/demo.sh start
scripts/demo.sh status    # memory of each container
scripts/demo.sh stop      # stops everything, keeps the data
```

| Page | Address |
|---|---|
| Shop, pipeline and dashboard | http://localhost:8090 |
| Metabase, to explore or edit | http://localhost:3030, `demo@lakehouse.local` and `METABASE_ADMIN_PASSWORD` in `.env` |
| Trino | http://localhost:8082, any user name |

On a new platform, `start` also launches a first batch, which brings the
customers and products. Wait for it to finish before showing the dashboard.

## Memory

Measured on Linux with 4 cores, as the memory of all containers together:

| Situation | Memory |
|---|---|
| Orders arriving live, dashboard open | 6.4 GB |
| The same, while a batch runs | 8.6 GB at most |

`scripts/demo.sh` gets there by giving each Spark application one executor instead
of two, with less memory per process (`config/spark/spark-defaults.demo.conf`).

Give Docker 10 GB; below 9 GB the script refuses to start. Monitoring does not
fit next to the demo on a 16 GB computer, so `start` stops it.

On Windows, WSL also keeps files in memory and gives them back late. Two lines in
`%UserProfile%\.wslconfig` help, followed by `wsl --shutdown`:

```ini
[wsl2]
memory=10GB
[experimental]
autoMemoryReclaim=gradual
```

If the computer still runs short: close the browser tabs you do not need, drop
one batch at a time (the page enforces this), and stop the demo when you are done.

## A five-minute scenario

1. **The shop.** Set *Autres visiteurs* to *Calme*. Simulated customers now order too.
2. **One order.** Fill a basket and order. On the right, the order moves from Kafka
   to Bronze, Silver and Gold. Each step lights up when the row can be read in that
   table, so the times are real.
3. **One bad order.** Click *Tester une commande invalide*. It stops before Silver,
   with the rules that it broke.
4. **The dashboard.** Open *Tableau de bord*. The tab *En direct* refreshes every
   minute. Your order is in *Dernières commandes*.
5. **A batch.** Back in the shop, click *Déposer un lot*. Five files of a past day
   arrive, and Airflow runs the pipeline. When it ends, the tab *Business* has one
   more day.

Expect about 45 seconds from order to Gold, more while a batch runs, and six to
seven minutes for a batch of one day (4 cores).

## What is real and what is simulated

| Real | Simulated |
|---|---|
| Kafka events, Spark processing, Delta tables | The shop, its customers and products |
| Quality checks and rejected records | The other visitors, and about 2% of bad events |
| Airflow runs | The content of the batch files |

## Why two kinds of figures

*En direct* is computed from Silver at each refresh. *Business* reads the Gold
tables, which are rebuilt and reconciled at the end of each batch. A live figure is
fresh; a Gold figure is checked.

## Change the dashboard

Edit it in Metabase, or edit [`config/dashboard.yaml`](../config/dashboard.yaml),
move the old dashboard to the trash in Metabase, and run `scripts/demo.sh dashboard`.
