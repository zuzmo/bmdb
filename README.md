<p align="center">
    <img src="https://user-images.githubusercontent.com/6065007/141310364-62d7eebb-2cbb-4949-80ed-5cd20f705405.png">
</p>

<div class="column" align="middle">
  <a href="https://godoc.org/github.com/bmdb/bmdb"><img src="https://godoc.org/github.com/bmdb/bmdb?status.svg" /></a>
  <a href="https://goreportcard.com/report/github.com/bmdb/bmdb"><img src="https://goreportcard.com/badge/github.com/bmdb/bmdb" /></a>
  <a href="https://github.com/bmdb/bmdb/actions/workflows/go.yml"><img src="https://github.com/bmdb/bmdb/actions/workflows/go.yml/badge.svg"/></a>
  <a href="https://codecov.io/gh/bmdb/bmdb"><img src="https://codecov.io/gh/bmdb/bmdb/branch/master/graph/badge.svg?token=CupujOXpbe"/></a>
  <a href="https://raw.githubusercontent.com/bmdb/bmdb/master/LICENSE"><img src="http://img.shields.io/badge/license-Apache_2-blue.svg?style=flat-square"/></a>
  <a href="https://github.com/avelino/awesome-go#database"><img src="https://awesome.re/mentioned-badge.svg"/></a>
</div>

## What is BMDB?

English | [简体中文](https://github.com/bmdb/bmdb/blob/master/README-CN.md)

BMDB is a simple, fast, embeddable and persistent key/value store written in pure Go.

It supports fully serializable transactions and many data structures such as list、set、sorted set. All operations happen inside a Tx. Tx represents a transaction, which can be read-only or read-write. Read-only transactions can read values for a given bucket and a given key or iterate over a set of key-value pairs. Read-write transactions can read, update and delete keys from the DB.

We can learn more about BMDB in details on the documents site of BMDB: [BMDB Documents](https://bmdb.github.io/bmdb-docs/)

## Announcement

* v1.0.0 release, see for details: [https://github.com/bmdb/bmdb/releases/tag/v1.0.0](https://github.com/bmdb/bmdb/releases/tag/v1.0.0)
* v0.14.3 release, see for details: [https://github.com/bmdb/bmdb/releases/tag/v0.14.3](https://github.com/bmdb/bmdb/releases/tag/v0.14.3)
* v0.14.2 release, see for details: [https://github.com/bmdb/bmdb/releases/tag/v0.14.2](https://github.com/bmdb/bmdb/releases/tag/v0.14.2)
* v0.14.1 release, see for details: [https://github.com/bmdb/bmdb/releases/tag/v0.14.1](https://github.com/bmdb/bmdb/releases/tag/v0.14.1)

📢 Note: Starting from v0.9.0, **defaultSegmentSize** in **DefaultOptions** has been adjusted from **8MB** to **256MB**. The original value is the default value, which needs to be manually changed to 8MB, otherwise the original data will not be parsed. The reason for the size adjustment here is that there is a cache for file descriptors starting from v0.9.0 (detail see https://github.com/bmdb/bmdb/pull/164 ), so users need to look at the number of fds they use on the server, which can be set manually. If you have any questions, you can open an issue.

After **bmdb v1.0.0**, due to changes in the underlying data storage protocol, **the data of the old version is not compatible**. Please rewrite it before using the new version. And the current Bucket needs to be created manually. Please see the Bucket usage [documentation](./docs/user_guides/use-buckets.md) for details.

## Architecture
![bmdb-架构图](./docs/img/bmdb-架构图.png)


 Welcome [contributions to BMDB](https://github.com/bmdb/bmdb#contributing).

## Quick start

### Install BMDB

To start using BMDB, first needs [Go](https://golang.org/dl/) installed (version 1.18+ is required).  and run go get:

```
go get -u github.com/bmdb/bmdb
```

### Opening a database

To open your database, use the bmdb.Open() function,with the appropriate options.The `Dir` , `EntryIdxMode`  and  `SegmentSize`  options are must be specified by the client. About options see [here](https://github.com/bmdb/bmdb#options) for detail.

```go
package main

import (
    "log"

    "github.com/bmdb/bmdb"
)

func main() {
    // Open the database located in the /tmp/bmdb directory.
    // It will be created if it doesn't exist.
    db, err := bmdb.Open(
        bmdb.DefaultOptions,
        bmdb.WithDir("/tmp/bmdb"),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    ...
}
```

## Documentation

<details>
  <summary><b>Buckets</b></summary>

- [Using buckets](./docs/user_guides/use-buckets.md)
</details>

<details>
  <summary><b>Pairs</b></summary>

- [Using key/value pairs](./docs/user_guides/use-kv-pair.md)
</details>

<details>
  <summary><b>Iterator</b></summary>

- [Iterating over keys](./docs/user_guides/iterator.md)
</details>

<details>
  <summary><b>Data Structures</b></summary>

- [List](./docs/user_guides/data-structure.md#list)
- [Set](./docs/user_guides/data-structure.md#set)
- [Sorted Set](./docs/user_guides/data-structure.md#sorted-set)
</details>

<details>
  <summary><b>Database Options</b></summary>

- [Options](./docs/user_guides/options.md)
</details>

<details>
  <summary><b>CRDT multiprocess testing</b></summary>

  - The repository includes an optional CRDT multiprocess integration harness that appends compact CRDT ops to an on-disk op.log and replays them on DB open.

  - To enable verbose CRDT debug logging set the `Options` field `CRDTDebugLogs` to `true` when opening the DB. Example:

```go
opt := bmdb.DefaultOptions
opt.EnableCRDT = true
opt.CRDTPreserve = false // (optional) keep on-disk artifacts for debugging
opt.CRDTDebugLogs = true
db, err := bmdb.Open(opt)
```

  - The project provides an external integration script that spawns helper processes and validates the op.log. From the repository root run:

```bash
bash scripts/run_crdt_integration.sh
```

  - There is also an opt-in go test that runs the OS-process based integration. Set the environment variable `RUN_CRDT_OS=1` before running `go test` to exercise the subprocess path.

</details>

<details>
  <summary><b>More Operation</b></summary>

- [More Operation](./docs/user_guides/others.md)
</details>

<details>
  <summary><b>Comparison</b></summary>

- [Comparison](./docs/user_guides/comparison.md)
</details>

<details>
  <summary><b>Benchmark</b></summary>

- [Benchmark](./docs/user_guides/benchmarks.md)
</details>

## Contributors

Thank you for considering contributing to BMDB! The contribution guide can be found in the [CONTRIBUTING](https://github.com/bmdb/bmdb/blob/master/CONTRIBUTING.md) for details on submitting patches and the contribution workflow.

<a href="https://github.com/bmdb/bmdb/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=bmdb/bmdb" />
</a>

## Acknowledgements

This package is inspired by the following:

- [Bitcask-intro](https://github.com/basho/bitcask/blob/develop/doc/bitcask-intro.pdf)
- [BoltDB](https://github.com/boltdb)
- [BuntDB](https://github.com/tidwall/buntdb)
- [Redis](https://redis.io/)
- [Sorted Set](https://github.com/wangjia184/sortedset)

## License

The BMDB is open-sourced software licensed under the [Apache 2.0 license](https://github.com/bmdb/bmdb/blob/master/LICENSE).
