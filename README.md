# gno-node-supervisor

`gnosupervisor` runs one gno.land node (`gnoland`) as its child process and moves it to the next
release at each coordinated upgrade recorded in the chain's upgrade ledger.

Work in progress: the first milestone, the supervisor from
[gnolang/gno#6530](https://github.com/gnolang/gno/pull/6530) with a container image and CI, is
under review.

Built on [gno.land](https://gno.land).
