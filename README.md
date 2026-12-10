# FilaMan Bambuddy Plugin

## Spoolman mode: API key permissions

If Bambuddy runs in Spoolman mode and its inventory sync is disabled in this
plugin, spools are assigned to AMS slots through Bambuddy's slot-assignment
route (`POST /api/v1/spoolman/inventory/slot-assignments`). The Bambuddy API
key needs `inventory:update` for this, plus `inventory:read` for the readback
that verifies the assignment.

In inventory-only mode, and for Bambuddy versions without that route (HTTP
405, or the unknown-route 404 `{"detail": "Not Found"}`), the plugin falls back to the legacy link endpoints
(`/api/v1/spoolman/spools/{id}/link` and `/unlink`). Bambuddy protects these
with the `filaments:update` permission, which API keys often lack.

If Bambuddy rejects the assignment (for example a 4xx answer, or the readback
shows another spool), FilaMan leaves the slot unchanged and the assign fails.
If the assignment cannot be verified (readback failed, status unknown), the
assign continues and the log says so.

Linking failures (for example a missing permission) are written to the log and
listed under `spoolman_link_errors` in the driver health info.
