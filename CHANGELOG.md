# Changelog

## [0.1.0-alpha.2](https://github.com/dedalus-labs/raft/compare/v0.1.0-alpha.1...v0.1.0-alpha.2) (2026-12-18)


### Features

* **raft:** commit on the leader's disk and a quorum's receipt ([7cf9f78](https://github.com/dedalus-labs/raft/commit/7cf9f784701fdf0676557f630c47f7e2876b84d5))
* **raft:** let a configuration carry a commit rule ([#16](https://github.com/dedalus-labs/raft/issues/16)) ([12cf27f](https://github.com/dedalus-labs/raft/commit/12cf27f46f3e17ac91d5af54044b165bdea62f57))
* **raft:** switch the commit rule through the log ([#15](https://github.com/dedalus-labs/raft/issues/15)) ([c2ee2f3](https://github.com/dedalus-labs/raft/commit/c2ee2f3e68f1e7b69d5f15c4b62ac3a3a0cdc551))


### Bug Fixes

* **raft:** end the lease when the leader appends a configuration ([#13](https://github.com/dedalus-labs/raft/issues/13)) ([c39a3ed](https://github.com/dedalus-labs/raft/commit/c39a3edc0e4df09bb0ef8787ce2a945667c3cd3f))
* **raft:** heartbeat only what a follower acknowledged durably ([#9](https://github.com/dedalus-labs/raft/issues/9)) ([fcca43a](https://github.com/dedalus-labs/raft/commit/fcca43a4942bba606d199ca77385b7104d28fde8))
* **raft:** restate durable acknowledgments the network lost ([#14](https://github.com/dedalus-labs/raft/issues/14)) ([15c1441](https://github.com/dedalus-labs/raft/commit/15c14413ddcf8fcae15e6ec51d76a81df0059090))

## [0.1.0-alpha.1](https://github.com/dedalus-labs/raft/compare/v0.0.1...v0.1.0-alpha.1) (2026-11-30)


### ⚠ BREAKING CHANGES

* **core:** rename cloud9 to basisdb

### Features

* **consensus:** choose joint consensus for multi-voter changes ([a433a8b](https://github.com/dedalus-labs/raft/commit/a433a8bb61adf3a831a5bb266a329d11fc2fad3b))
* **consensus:** compact the log and install snapshots ([6596507](https://github.com/dedalus-labs/raft/commit/6596507e83b785563f7e86b8e0c1e0cc9ba1280d))
* **consensus:** guard membership changes, check quorum, commit a no-op per term ([eafedf0](https://github.com/dedalus-labs/raft/commit/eafedf08e19782b9200b907e0f46e5b33b26df39))
* **consensus:** heartbeat followers that are receiving a snapshot ([ee141e4](https://github.com/dedalus-labs/raft/commit/ee141e470a5bac2630da654a48ff7e28baf3babc))
* **consensus:** serve lease reads under bounded clock drift ([a30fd18](https://github.com/dedalus-labs/raft/commit/a30fd18471bfad230ec0b278bebd717bc49e0fa6))
* **consensus:** track replication progress per follower ([d69e57c](https://github.com/dedalus-labs/raft/commit/d69e57c32bfee5638dcef440bb6aed2f129d0a34))
* **consensus:** transfer leadership with a pending target ([1a39831](https://github.com/dedalus-labs/raft/commit/1a39831deef9e8e2ec6b8b146bd5cb9e14be46bc))
* introduce core and consensus crates ([9c8b0ac](https://github.com/dedalus-labs/raft/commit/9c8b0ac5994f70ebc84023d062d5e509b1b5b55c))
* **node:** add durable replicated KV foundation ([ee30345](https://github.com/dedalus-labs/raft/commit/ee30345bbed3a5dc8d3c46bee477e7248c33c3c8))
* **node:** ingest NDJSON into tables without a schema ([93c1fd4](https://github.com/dedalus-labs/raft/commit/93c1fd44b7d74b78c3407a71a961752f30b11aa6))
* **node:** replace a member that rejoins under a new incarnation ([c29bf48](https://github.com/dedalus-labs/raft/commit/c29bf48335f5bc8dce93dbe6d6067245d8fdfc32))


### Bug Fixes

* **consensus:** acknowledge only the entries an append covers ([7404946](https://github.com/dedalus-labs/raft/commit/7404946bcc2f2973b586cefc211ec1f76cb6c7b4))
* **consensus:** answer an append below the commit index with the commit ([5cc5f93](https://github.com/dedalus-labs/raft/commit/5cc5f9309b484189798a238149ed7ad58f3e0ea8))
* **consensus:** answer the vote request a step-down was caused by ([4824b67](https://github.com/dedalus-labs/raft/commit/4824b67a4bcaedf846ef21cc646c2cdde86cd25f))
* **consensus:** bound uncommitted proposals ([b9e5869](https://github.com/dedalus-labs/raft/commit/b9e58697a24b7468b09c73b0a38fbc568415af77))
* **consensus:** confirm each read index with its own quorum round ([667e5c3](https://github.com/dedalus-labs/raft/commit/667e5c3ab8480d5dd1e62b3ca468be0918d0d814))
* **consensus:** fence lease reads after a leadership transfer ([be44576](https://github.com/dedalus-labs/raft/commit/be44576b2fddadc62da9887cb803f9b99cf89d93))
* **consensus:** fence read indexes ([ac1e943](https://github.com/dedalus-labs/raft/commit/ac1e943db6e6cf797b116fb5b663d6400ec453ed))
* **consensus:** grant votes without consulting the receiver's configuration ([fbc4362](https://github.com/dedalus-labs/raft/commit/fbc4362dcb4d39266d475c7eaa237d608ab12c36))
* **consensus:** handle a leader's message on the step down it causes ([5b850da](https://github.com/dedalus-labs/raft/commit/5b850da8560b7054467c494b7a668e1e73614dcf))
* **consensus:** harden election transitions ([fcdaa9c](https://github.com/dedalus-labs/raft/commit/fcdaa9c4795324035eadefe4654e7db35624ab54))
* **consensus:** ignore disruptive vote requests while a leader holds a quorum ([c9874e5](https://github.com/dedalus-labs/raft/commit/c9874e55788b3a372a5eb0577ad068c9d38ef6ab))
* **consensus:** keep a restarted follower from voting inside a lease ([c0253e5](https://github.com/dedalus-labs/raft/commit/c0253e5787f560ef32e6cfbf03b4a04ef7f6ab7d))
* **consensus:** leave snapshot state only on a reported outcome ([1a4c082](https://github.com/dedalus-labs/raft/commit/1a4c0825f2af45e7ea30763561e0346565a4830f))
* **consensus:** never lower a follower's commit index ([0efdaf3](https://github.com/dedalus-labs/raft/commit/0efdaf32fdc6c6ccc043ab6bafb6b1611712d711))
* **consensus:** repair snapshot compaction ([157a8e5](https://github.com/dedalus-labs/raft/commit/157a8e508f94723ce1bf01856122c218853aebab))
* **consensus:** send a snapshot to a follower whose window filled ([d8bc71e](https://github.com/dedalus-labs/raft/commit/d8bc71e5b30ff2f46eb74592fecc2453116c4a9b))
* **node:** send heartbeats on a path that never waits behind appends ([b41a6c1](https://github.com/dedalus-labs/raft/commit/b41a6c1862ecc8df8b3190912c016d76dfa14874))
* **raft:** fence read indexes ([6a89673](https://github.com/dedalus-labs/raft/commit/6a896737f238176078ec9b8720464a9878fb3381))
* **raft:** harden election transitions ([8f2df9e](https://github.com/dedalus-labs/raft/commit/8f2df9ee02d73e25183505c353ed6a8811ef91c9))
* **raft:** repair snapshot compaction ([8326c92](https://github.com/dedalus-labs/raft/commit/8326c924e227e54a1e582546f4963a48bfe77033))
* rename cloud9 consensus dependencies ([9b914cb](https://github.com/dedalus-labs/raft/commit/9b914cb896db3c6d2b38a43bbd05cdb7ce808e2f))


### Performance

* **node:** write the log and apply outside the machine lock ([2cd6398](https://github.com/dedalus-labs/raft/commit/2cd6398c623ef85e119fd80fe527806b835803c5))


### Refactoring

* **core:** rename cloud9 to basisdb ([e609967](https://github.com/dedalus-labs/raft/commit/e609967c50f7c4dc80449b7363ba4d84f5a6c918))


### CI

* **release:** keep versions below 1.0 and start at 0.1.0-alpha.1 ([0d95ce3](https://github.com/dedalus-labs/raft/commit/0d95ce35210c878ddb23ba00b0d5fd08364eae43))
