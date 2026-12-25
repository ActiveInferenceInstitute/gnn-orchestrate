# Recovery, observability and limits of the evidence

A frozen SQL fixture captured a waiting run from the baseline commit `e2b3e77`. The upgraded coordinator opened it, reproduced its existing journal digest and call ID, and completed the same human task. Two concurrent resume attempts committed one call and one delivery. In another test the router paused during a frontier calculation. The coordinator accepted cancellation on a separate connection, then discarded the delayed proposal. These controlled interleavings test the invariants directly. Replicas on different hosts, network filesystems and a shared database across independent coordinators would require separate qualification.

The operator replay recomputes the workflow digest, event hash chain and stored result digests. A mismatch produces an error. The separate trace export projects a verified replay into structural fields for visualization including ticks, call states and declared port names. It omits payloads, actor identifiers, prompts, error text and adapter configurations. Application-provided run and port names remain visible. The hash chain detects inconsistency when the receipt or journal head is available for comparison. Independent custody of a recorded digest is needed against wholesale replacement of a local database.

The source includes fixtures, executable workloads, the measurement script, and machine-readable measurements. The same clean Linux environment can execute the runnable example and verify the model-source hashes before interpreting the results, following the separation of computational replication from external validation discussed by Peng [@peng2011]. The next empirical questions concern independent services that honor idempotency keys under network failure, operators handling actual approvals, and how frontier selection scales under different graph shapes.

## Why the feedback step adds no evidence

Let $S$ denote the hidden state, $H$ the observation history already available and $F=f(H)$ the posterior message returned along a deterministic feedback edge. Given a history of positive probability, the message has one possible value. Thus $p(s\mid H,F)=p(s\mid H)$ on the support of the joint law and $I(S;F\mid H)=0$. A recipient that lacks part of the history can still learn from that message. The conditioning set is essential.

The fixture illustrates the distinction. Starting at even odds, the microphone supplies a likelihood ratio of four and the lamp supplies two. The combined odds are eight to one. Copying the posterior to the next tick under the identity transition leaves the probability at $8/9$. Treating the entire returned estimate as fresh independent evidence relative to the same uniform prior would give odds of $64$ to one and probability $64/65$. The latter number is a counterfactual error, absent from the recorded run.

A change in tick is insufficient to establish independence. Delays break scheduling cycles. Preserving evidence ancestry addresses repeated observations. Neither mechanism establishes the statistical independence of distinct physical signals.

# Conclusion

The coordinator keeps together three things that a bare message lacks: the logical time at which evidence was produced, the identity of that evidence, and a durable record of each call. In the two-model example the ringing probability rose from 0.8 to 8/9, and the feedback step left it there, as the conditional independence argument requires. Competing resumes, a cancellation during a pending calculation and an upgrade from an older database each left one consistent record. An indexed lookup removed the cost of decoding the whole history in the measured access pattern. The guarantee stops at the local record. External services must honor idempotency keys, and the statistical independence of two signals remains a judgment of the modeler.

# Availability

The coordinator, the beacon models, the receipts and the measurement scripts are in the [public repository](https://github.com/ActiveInferenceInstitute/gnn-orchestrate). Version 2026.12.16 is archived on Zenodo [@gnnorchestrate]. The router [@gnnrouter] and the viewer that draws the exported traces [@gnnviz] have their own archives. The repository, including this text and its figures, is available under the Apache License 2.0.

## Authorship and AI assistance

Daniel Ari Friedman is the named author. AI tools, including Claude, assisted with numerical checks, literature search, figures and writing. This is a preprint. The computational checks do not constitute independent peer review.
