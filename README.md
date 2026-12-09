# FilaMan Bambuddy Plugin

## Spoolman mode: API key permissions

If Bambuddy runs in Spoolman mode and its inventory sync is disabled in this
plugin, spools are linked to AMS slots through Bambuddy's Spoolman link
endpoints (`/api/v1/spoolman/spools/{id}/link` and `/unlink`). Bambuddy protects
these with the `filaments:update` permission, so the Bambuddy API key needs
`filaments:update` in addition to the inventory permissions.

Linking failures (for example a missing permission) are written to the log and
listed under `spoolman_link_errors` in the driver health info.
