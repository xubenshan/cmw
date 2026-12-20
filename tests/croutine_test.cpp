#include <iostream>

#include <cmw/croutine/croutine.h>

using hnu::cmw::croutine::CRoutine;
using hnu::cmw::croutine::RoutineState;

int main() {
    CRoutine routine([]() {
        CRoutine::Yield(RoutineState::IO_WAIT);
    });
    routine.set_state(RoutineState::READY);
    if (routine.Resume() != RoutineState::IO_WAIT) {
        std::cerr << "Coroutine did not yield in IO_WAIT\n";
        return 1;
    }
    routine.Stop();
    if (routine.Resume() != RoutineState::FINISHED) {
        std::cerr << "Stopped coroutine did not finish on resume\n";
        return 1;
    }
    return 0;
}

