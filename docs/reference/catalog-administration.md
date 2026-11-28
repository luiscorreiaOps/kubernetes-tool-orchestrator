# Local catalog administration

Provide a separate administrative executable for encrypted backup, verification,
and restore-to-file. It must not be included in a session image or exposed as a
model-call endpoint. The operator selects the tenant, paths, and object name.

Inputs have finite byte/structure limits. The key is a private regular file with
exactly 32 bytes. One writer holds an exclusive OS lock on a private backup
directory. Ciphertext is published and its directory synchronized before success.
Never overwrite an existing backup or restore file implicitly.

Restore validates authentication, tenant/object scope, schemas, and relationships
before creating a private output file. It does not update a live registry, restore
old authorization automatically, replay invocations, or recreate sessions. Logs
contain controlled status only, never key material or snapshot contents.
