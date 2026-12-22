# Experiment A: Upstream Revision Invalidation Benchmark (Conservative vs Graded)

- Generated: `2026-12-21T13:01:28Z`
- Backend: `docker`
- Corpus: `74` auto-generated AST revisions, `168` (revision, downstream) pairs, `3` timing repeats (median)
- Ground truth protocol: **Constructive + Differential Oracle** (semantic-preserving transforms guaranteed unaffected by construction; mutation affectedness measured strictly by fixed-seed exported API + black-box HTTP contract oracle).

## Mode Comparison Summary

| Mode | Gate Runs | Early Cutoffs | Sum Median Gate Time | Median Single Gate | Median Impact Analysis | Needs Attention | Misses / Oracle-Affected | Weak-Evidence Accepts | FPs / Semantic-Preserving (Comment+Fmt / Refactor) | Indeterminate / Mutations |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `conservative` | 154 | 0 | 115.27s | 0.762s | 0.773s (max 2.806s) | 17 | **17/48 (35.4%)** | 0 | **6/61 (9.8%)** (0/33, 6/28) | 56/107 (52.3%) |
| `graded` | 130 | 22 | 98.51s | 0.778s | 2.136s (max 2.568s) | 37 | **0/48 (0.0%)** | 13 | **15/61 (24.6%)** (5/33, 10/28) | 56/107 (52.3%) |

## Measured Empirical Buckets

| Bucket | Pairs |
|---|---:|
| `preserved_unaffected` | 61 |
| `affected_test_failed` | 24 |
| `affected_test_green` | 24 |
| `indeterminate` | 56 |
| `mutation_unreachable_unaffected` | 3 |

## Key H2 Slice: Oracle-Affected Yet Downstream Tests Green

| Mode | Affected-Green Pairs | Silent Accepts (Missed) | Caught via Needs Attention | Halted Behind Upstream | Accepted via Coverage Evidence |
|---|---:|---:|---:|---:|---:|
| `conservative` | 24 | **17** | **2** | 5 | 0 |
| `graded` | 24 | **0** | **4** | 7 | 13 |

## Per-Operator Breakdown

| Kind | Operator | Pairs | Oracle Affected | Affected+Green | Cons Gate Runs | Graded Gate Runs | Graded Cutoffs | Cons Miss | Graded Miss | Graded WeakEv | Graded FP |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `semantic_preserving` | `format_whitespace` | 5 | 0 | 0 | 5 | 0 | 5 | 0 | 0 | 0 | 0 |
| `semantic_preserving` | `comment_doc` | 14 | 0 | 0 | 14 | 0 | 14 | 0 | 0 | 0 | 0 |
| `semantic_preserving` | `comment_inline` | 14 | 0 | 0 | 14 | 12 | 0 | 0 | 0 | 0 | 5 |
| `semantic_preserving` | `rename_local` | 14 | 0 | 0 | 12 | 12 | 0 | 0 | 0 | 0 | 5 |
| `semantic_preserving` | `extract_local` | 14 | 0 | 0 | 14 | 12 | 0 | 0 | 0 | 0 | 5 |
| `mutation` | `const_string_mutate` | 9 | 6 | 6 | 5 | 6 | 3 | 0 | 0 | 6 | 0 |
| `mutation` | `string_literal_mutate` | 21 | 6 | 6 | 21 | 19 | 0 | 6 | 0 | 3 | 0 |
| `mutation` | `return_mutate` | 14 | 9 | 4 | 12 | 10 | 0 | 3 | 0 | 0 | 0 |
| `mutation` | `type_add_field` | 14 | 0 | 0 | 10 | 14 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `sig_add_param` | 11 | 9 | 1 | 9 | 9 | 0 | 1 | 0 | 0 | 0 |
| `mutation` | `init_noop` | 5 | 0 | 0 | 5 | 5 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `init_behavior` | 5 | 5 | 4 | 5 | 3 | 0 | 4 | 0 | 1 | 0 |
| `mutation` | `cond_negate` | 14 | 10 | 0 | 14 | 14 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `stmt_delete_guard` | 14 | 3 | 3 | 14 | 14 | 0 | 3 | 0 | 3 | 0 |
