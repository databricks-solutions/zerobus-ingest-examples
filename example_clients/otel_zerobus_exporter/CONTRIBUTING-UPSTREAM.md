# Proposing `zerobusexporter` to OpenTelemetry Collector Contrib

This page lists the steps to propose the Zerobus Ingest exporter in `zerobusexporter/` to
[opentelemetry-collector-contrib](https://github.com/open-telemetry/opentelemetry-collector-contrib),
and checks each contrib requirement against this folder. Each requirement is marked Met or
Gap, with the contrib document it comes from. The person who submits the component does every
step on this page. `DESIGN.md` is the design, written in the shape of the donation issue.

Contrib's own guide is [Donating new components](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md).
It says that a component doesn't need to be in contrib to be used or distributed, and that a vendor
component can stay in its own repository, published as a Go module and listed in the
[OpenTelemetry registry](https://opentelemetry.io/ecosystem/registry/). Whether to donate the
component or to publish it and list it in the registry is the owner's decision (`DESIGN.md` open
question Q9). Steps 1 and 2 apply either way.

## Steps

1. Publish the component outside contrib. Tag the module so that it can be fetched as a Go module
   ([Publishing your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#publishing-your-component)).
   The module path is
   `github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter`,
   so its tag is `example_clients/otel_zerobus_exporter/zerobusexporter/v<version>`.
2. List it in the registry and gather usage
   ([Distributing your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#distributing-your-component),
   [adding to the registry](https://opentelemetry.io/ecosystem/registry/adding/)). Contrib asks for
   usage outside the repository before a donation.
3. Settle the license and the contributor license agreement (CLA), as in checklist rows 13 and 14.
   Contrib is under Apache-2.0, and commits need a CLA signed with the Cloud Native Computing
   Foundation (CNCF).
4. Find a sponsor and code owners
   ([Adding your component to the opentelemetry-collector-contrib repository](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#adding-your-component-to-the-opentelemetry-collector-contrib-repository)).
   The sponsor is a contrib approver or maintainer from a different company than the submitter, who
   agrees to review the code. The guide names the `#otel-collector-dev` CNCF Slack channel and the
   Collector special interest group (SIG) meetings as the places to ask. The component needs at least three code owners, one
   of them an approver or maintainer.
5. Open the new-component issue with the
   [component donation form](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/.github/ISSUE_TEMPLATE/new_component.yaml).
   `DESIGN.md` section 13 has short answers for each field, as a starting point only: contrib's rules
   on AI-assisted contributions (checklist row 15) mean that the submitter writes the final text.
6. After the issue is accepted, send the donation pull requests (PRs)
   ([Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation)):
   - first PR: the structure (README, configuration, factory), with stability `development`, after
     the guide's `make` targets pass, from `make checkdoc` through `make addlicense`.
   - second PR: the implementation (the row mapping, the streams, and the token provider), split if it
     is over the recommended size.
   - last PR: stability `alpha`, `contrib` in `metadata.yaml` `distributions`, and the component in
     `cmd/otelcontribcol/builder-config.yaml`.
7. Ship it in a distribution. At `alpha`, the component can go into the `otelcol-contrib`
   distribution through its
   [release manifest](https://github.com/open-telemetry/opentelemetry-collector-releases/blob/main/distributions/otelcol-contrib/manifest.yaml)
   in opentelemetry-collector-releases
   ([Releasing New Components](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#releasing-new-components)).
   Until then, it ships in this folder's own minimal distribution, `otelcol-zerobus`, built with
   the OpenTelemetry Collector Builder from `builder-config.yaml`.

## Checklist

| # | Requirement | State | In this folder | Contrib document |
| :---- | :---- | :---- | :---- | :---- |
| 1 | Build and host the component outside contrib first | Met | The module lives in this examples repository and builds into `otelcol-zerobus` with the Collector Builder | [Building your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#building-your-component) |
| 2 | Publish it as a tagged Go module, and list it in the registry | Gap | No module tag and no registry entry | [Publishing your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#publishing-your-component), [Distributing your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#distributing-your-component) |
| 3 | Implement `component.Component`, a configuration structure, and the component itself, with the config and factory file pattern of existing components | Met | `config.go`, `factory.go`, `exporter.go`, and their tests, modeled on contrib exporters | [Building your component](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#building-your-component), [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 4 | Use exporterhelper rather than the exporter's own batching, retries, or worker pools | Met | The queue, batching, timeout, and retries are exporterhelper's | [General Recommendations](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#general-recommendations) |
| 5 | Its own `go.mod` | Met | `zerobusexporter/go.mod`, with every module pinned to an exact version | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 6 | A Makefile that only has `include ../../Makefile.Common` | Gap | `zerobusexporter/Makefile` has standalone targets, because there is no `Makefile.Common` outside contrib. Replace it on donation | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 7 | End-to-end tests or a mock backend, and 80% or more code coverage | Met | Unit tests, golden row-mapping tests, and an in-process fake Zerobus server that the real SDK connects to. Coverage: `zerobusexporter` 91.3%, `internal/rowmap` 95.4%, `internal/proto` 96.7% | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 8 | A README with configuration and usage, and commented test YAML | Met | `zerobusexporter/README.md` (status block generated by `mdatagen`), and `zerobusexporter/testdata/config.yaml` with a comment on every key | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 9 | `metadata.yaml` with `type`, `status.class`, and stability `development` | Met | `type: zerobus`, `class: exporter`, `development: [traces, logs, metrics]`, `distributions: []` | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation), [component stability](https://github.com/open-telemetry/opentelemetry-collector/blob/main/docs/component-stability.md#development) |
| 10 | Code owners in `metadata.yaml`, and `CODEOWNERS` generated from it with `make gencodeowners` | Gap | `codeowners.active` is empty | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation), [Becoming a Code Owner](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#becoming-a-code-owner) |
| 11 | A sponsor, and at least three code owners, one of them an approver or maintainer | Gap | None named | [Adding your component to the opentelemetry-collector-contrib repository](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#adding-your-component-to-the-opentelemetry-collector-contrib-repository) |
| 12 | Components that cover similar use cases, the reasoning, the telemetry types, and the configuration options | Met | `DESIGN.md` sections 2, 3, 5, and 13 | [Adding your component to the opentelemetry-collector-contrib repository](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#adding-your-component-to-the-opentelemetry-collector-contrib-repository), [donation form](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/.github/ISSUE_TEMPLATE/new_component.yaml) |
| 13 | Apache-2.0, with the `Copyright The OpenTelemetry Authors` and `SPDX-License-Identifier: Apache-2.0` header (`make addlicense`) | Gap | This folder is under the repository's [LICENSE.md](https://github.com/databricks-solutions/zerobus-ingest-examples/blob/main/LICENSE.md), not Apache-2.0, and its Go files carry no license header. Relicensing or donating the code under Apache-2.0 is the owner's decision | [contrib LICENSE](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/LICENSE), [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 14 | A signed CNCF CLA for every commit author, checked by EasyCLA | Gap | The submitter signs it. Contrib's AGENTS.md says that the EasyCLA check fails when a `Co-authored-by:` trailer references an account that hasn't signed the CLA, which blocks a PR from being merged | [AGENTS.md](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/AGENTS.md) |
| 15 | AI-assisted contributions: the submitter writes the PR description and every issue or PR comment, checks the "I, a human, wrote this pull request description myself" box, and discloses AI help with an `Assisted-by:` trailer, not `Co-authored-by:` | Gap | The code and these documents were written with AI help, so the donation PRs need their own human-written descriptions, comments, and commit trailers | [AI-assisted contributions](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#ai-assisted-contributions), [AGENTS.md](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/AGENTS.md), [PR template](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/.github/pull_request_template.md) |
| 16 | Code that reviewers can align with the repository's practices | Gap | The exporter fetches its own OAuth tokens (`tokenprovider.go`), because the pure-Go SDK `v0.1.0` reads at most 4,096 bytes of the token response ([`oauth.go`](https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/auth/oauth.go)). Reviewers can ask why a component carries its own OAuth client. The provider can go after the SDK reads token responses over 4,096 bytes | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 17 | No known vulnerability in the module's dependencies (contrib runs `govulncheck` for every module) | Met | The module pins `golang.org/x/net` `v0.64.0`. On 2026-12-13, `govulncheck` v1.10.0 reported no vulnerabilities in the module or in the `otelcol-zerobus` binary that `builder-config.yaml` builds | [Makefile.Common](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/Makefile.Common) |
| 18 | Portable code that builds with `CGO_ENABLED=0` | Met | The pure-Go SDK needs no cgo, and the distribution builds with `CGO_ENABLED=0` | [Portable Code](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#portable-code), [contrib Makefile](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/Makefile) |
| 19 | A changelog entry for each PR | Gap | Written in contrib with its `.chloggen` tooling, on each donation PR | [Changelog](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#changelog) |
| 20 | The repository checks before the first PR (`make checkdoc`, `checkmetadata`, `checkapi`, `goporto`, `crosslink`, `generate`, and the rest of the guide's list), and the component in `versions.yaml` | Gap | They run only inside contrib. `go vet`, `gofmt`, `go test`, and `mdatagen` pass here | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation) |
| 21 | `alpha` stability, the `contrib` distribution, and the `otelcol-contrib` release manifest | Gap | Later stage: `distributions` stays empty until the last donation PR | [Donation](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#donation), [Releasing New Components](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md#releasing-new-components) |

## Open design questions

`DESIGN.md` section 12 lists the open questions that a sponsor is likely to ask, among them stream
concurrency and whether one rejected record fails a stream. It also records the `record_id` decision: the
exporter writes `NULL`, because the format the OTLP endpoint generates isn't documented.
