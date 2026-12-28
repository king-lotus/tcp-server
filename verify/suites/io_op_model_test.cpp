// Gate G1: pure operation-machine oracle and scripted completion source F.
//
// This suite introduces no real ring and does not touch the production backend.
// io_op_spec is the independent operation-machine oracle (I1-I8, the three
// frozen counterexample trajectories, combined guards, and negative controls).
// fake_io is the scripted completion source that drives the same narrow
// prepare/submit/reap/cancel/drain seam with a virtual clock and controllable
// publication, reaping, and cancellation order.
//
// Both models must agree with the frozen contracts in docs/specs/hybrid-io/
// spec.md before G2 shares settlement with the synchronous E path.
#include "fake_completion_source.h"
#include "io_op_spec.h"

#include <cstdio>

int main() {
    int fails = 0;

    std::puts("A. io_op_spec: pure operation machine, guards, I1-I8, C-1..C-3");
    if (!io_op_spec::run_all_checks()) {
        std::printf("%s", io_op_spec::check_log().c_str());
        ++fails;
    } else {
        std::puts("   all operation-machine checks passed");
    }

    std::puts("B. fake_io: scripted completion source, ledger, negative controls");
    if (!fake_io::run_all_checks()) {
        std::puts("   fake_io checks failed (see diagnostics above)");
        ++fails;
    } else {
        std::puts("   all scripted completion checks passed");
    }

    if (fails == 0)
        std::puts("io_op_model_test: ALL PASS (0 failures)");
    else
        std::printf("io_op_model_test: FAILED (%d failure(s))\n", fails);
    return fails == 0 ? 0 : 1;
}
