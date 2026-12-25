# Contributing

ARK is Go 1.27 and the standard library only; please keep it that way.

```sh
make test         # go vet and go test -short ./...
go test ./...     # adds the longer cases (about a minute)
go test -race ./...   # before you send a change
```

The scripts in `scripts/` run real processes on local ports. [RUNNING.md](RUNNING.md)
lists the ports each one uses.

## Working with the sibling projects

Haven and Rewind depend on ARK. To change ARK and try the change in one of them,
put the repositories side by side and use a workspace file that is not committed:

```sh
cd ~/src            # ARK, Haven and Rewind cloned here
go work init ./ARK ./Haven
```

`go.work` is in `.gitignore`.

## Changes

- Small and focused, with a test that fails without the change.
- Describe what changed and why in the commit subject, in plain words.
- Security issues: see [SECURITY.md](SECURITY.md).
