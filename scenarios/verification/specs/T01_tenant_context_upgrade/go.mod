module github.com/acme/T01_tenant_context_upgrade

go 1.25.0

require github.com/acme/specrunner v0.0.0

replace github.com/acme/specrunner => ../specrunner

require github.com/acme/orderchecks v0.0.0

replace github.com/acme/orderchecks => ../orderchecks
