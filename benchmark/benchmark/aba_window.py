"""Count local ABA instances and their observable events inside a shared UTC window."""
import re

from benchmark.measurements import _distribution, _unix_us


_STARTED = re.compile(r'\bBenchmark ABA started round (\d+)\b')
_INPUT = re.compile(r'\bBenchmark ABA local input round (\d+) value (Zero|One)\b')
_DECIDED = re.compile(r'\bABA duration round (\d+) ms (\d+)\b')
_VERSION = 'Benchmark ABA lifecycle version 1'


def _duration(values):
    return dict(_distribution(values), min_ms=min(values) / 1000 if values else None,
                max_ms=max(values) / 1000 if values else None)


def aba_window(logs, replica_ids, start, end):
    """Each replica and leader round identifies one instance. Elapsed times are local."""
    durations, input_durations, replicas, decided_rounds = [], [], [], set()
    slowest = None
    for replica, log in zip(replica_ids, logs):
        instrumented = _VERSION in log
        records_decisions = (instrumented or 'ABA duration round ' in log
                             or 'Benchmark ABA instrumentation version' in log)
        starts, inputs, decisions = {}, {}, {}
        for line in log.splitlines():
            if 'ABA' not in line:
                continue
            if match := _DECIDED.search(line):
                target, extra = decisions, int(match[2])
            elif match := _STARTED.search(line):
                target, extra = starts, None
            elif match := _INPUT.search(line):
                target, extra = inputs, match[2]
            else:
                continue
            stamp = _unix_us(line)
            if stamp is None:
                raise ValueError(f'Missing ABA event timestamp at replica {replica}')
            leader_round = int(match[1])
            event = (stamp, extra)
            if target.setdefault(leader_round, event) != event:
                raise ValueError(f'Conflicting ABA event at replica {replica}, round {leader_round}')

        local_starts = {r for r, (at, _) in starts.items() if start <= at < end}
        local_inputs = {r: event for r, event in inputs.items() if start <= event[0] < end}
        local_decisions = {r: event for r, event in decisions.items() if start <= event[0] < end}
        decided_rounds.update(local_decisions)
        contained = carry = ambiguous = 0
        for leader_round, (decided, elapsed_ms) in local_decisions.items():
            if leader_round in local_inputs:
                input_at = local_inputs[leader_round][0]
                if input_at > decided:
                    raise ValueError(f'ABA input follows decision at replica {replica}, round {leader_round}')
                input_durations.append(decided - input_at)
            if leader_round in starts:
                allocated = starts[leader_round][0]
                if allocated > decided:
                    raise ValueError(f'ABA start follows decision at replica {replica}, round {leader_round}')
                if allocated < start:
                    carry += 1
                    continue
            elif not instrumented:
                # Old nodes report elapsed().as_millis(), rounded down. A
                # start straddling the boundary cannot be placed on either side.
                latest_start = decided - elapsed_ms * 1000
                if latest_start < start:
                    carry += 1
                    continue
                if latest_start - 999 < start:
                    ambiguous += 1
                    continue
            else:
                ambiguous += 1
                continue
            contained += 1
            durations.append(elapsed_ms * 1000)
            if slowest is None or elapsed_ms > slowest['duration_ms']:
                slowest = {'replica': replica, 'round': leader_round, 'decided_us': decided,
                           'duration_ms': elapsed_ms}

        replicas.append({
            'replica': replica,
            'starts': len(local_starts) if instrumented else None,
            'local_inputs': len(local_inputs) if instrumented else None,
            'local_zero_inputs': sum(value == 'Zero' for _, value in local_inputs.values()) if instrumented else None,
            'started_without_decision_by_end': len(local_starts - local_decisions.keys()) if instrumented else None,
            'decisions': len(local_decisions) if records_decisions else None,
            'carry_in_decisions': carry if records_decisions else None,
            'ambiguous_start_decisions': ambiguous if records_decisions else None,
            'started_and_decided': contained if records_decisions else None,
        })

    complete = all(row['starts'] is not None for row in replicas)
    counts = {}
    for key in ('starts', 'local_inputs', 'local_zero_inputs', 'started_without_decision_by_end',
                'decisions', 'carry_in_decisions', 'ambiguous_start_decisions', 'started_and_decided'):
        values = [row[key] for row in replicas]
        counts[key] = sum(values) if None not in values else None
    counts_complete = counts['decisions'] is not None
    return dict(counts, distinct_decided_rounds=len(decided_rounds) if counts_complete else None,
                duration=_duration(durations),
                local_input_to_decision=_duration(input_durations) if complete else None,
                decision_coverage_complete=counts_complete,
                all_starts_instrumented=complete, slowest=slowest, replicas=replicas)
