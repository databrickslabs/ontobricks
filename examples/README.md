# Examples

Ready-made contexts that OntoBricks imports into the registry when they are
missing.

| Folder | Context | Content |
|--------|---------|---------|
| [`example_customer/`](example_customer/README.md) | `example_customer` | Customer journey of an energy provider: ontology + mapping, graph not built |

## How an example folder works

A folder `examples/<name>/` holds one or more `*.obx` files, the same export
format as **Registry → Browse → Export**. Table references use the
`{{CATALOG}}` and `{{SCHEMA}}` tokens, resolved at install time.

- **Automatically:** at app startup (and in `make deploy`) every `*.obx` is
  imported if its context does not exist yet. An existing context is never
  modified, so renaming, editing or deleting it is safe. Disable with
  `EXAMPLE_SEED_ENABLED=false` in `scripts/deploy.config.sh`.
- **By hand:** each example ships an `install.sh` (also `make install-example`).

Adding an example only needs a new folder with its `.obx`.
