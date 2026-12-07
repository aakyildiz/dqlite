module dqrepro

go 1.26.8

require (
	github.com/antithesishq/antithesis-sdk-go v0.9.0
	github.com/canonical/go-dqlite/v3 v3.0.4
)

require (
	github.com/Rican7/retry v0.3.1 // indirect
	github.com/google/renameio v1.0.1 // indirect
	github.com/mattn/go-sqlite3 v1.14.53 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace github.com/canonical/go-dqlite/v3 => /src/go-dqlite
