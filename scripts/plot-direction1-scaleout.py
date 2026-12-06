#!/usr/bin/env python3
"""Make four measurement plots from the QA runner's scale-out JSON."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt


def quantities(scenario):
    samples = defaultdict(list)
    for sample in scenario['pod_metrics']:
        for pod in sample:
            name = pod['metadata']['name']
            if pod['metadata'].get('labels', {}).get('app') not in ('spark-worker', 'speed-layer'):
                continue
            for container in pod['containers']:
                usage = container['usage']
                cpu = usage['cpu']
                milli = float(cpu[:-1])/1e6 if cpu.endswith('n') else float(cpu[:-1])
                memory = usage['memory']
                mibs = float(memory[:-2])/1024 if memory.endswith('Ki') else float(memory[:-2])
                samples[name].append((milli,mibs))
    return [(name, max(x[0] for x in values), max(x[1] for x in values)) for name,values in samples.items()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('measurements', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    data = json.loads(args.measurements.read_text(encoding='utf-8'))
    if not data:
        raise ValueError('No measured scenarios to plot')
    counts = [row['worker_count'] for row in data]
    figure, axes = plt.subplots(2, 2, figsize=(11, 8), layout='constrained')
    speed, lag, resources, latency = axes.flat
    speed.plot(counts, [r['processed_rows_s_observed'] for r in data], 'o-', label='Spark, nonempty batches')
    speed.plot(counts, [r['producer_events_s'] for r in data], 's--', label='Producer ACK')
    speed.set(xlabel='Spark workers', ylabel='Records / second', xticks=counts, title='Measured throughput')
    speed.legend()
    for row in data:
        readings = row['lag']
        first = readings[0]['t_ms']
        lag.plot([(r['t_ms']-first)/1000 for r in readings], [r['lag'] for r in readings],
                 marker='.', label=f"{row['worker_count']} worker(s)")
    lag.set(xlabel='Seconds since scenario start', ylabel='Kafka offsets behind',
            title='Broker end minus HDFS ingest checkpoint')
    lag.legend()
    inventory = [(row['worker_count'], *item) for row in data for item in quantities(row)]
    if inventory:
        cpu_axis = resources.twinx()
        names = [f'{count}w · {name.rsplit("-",1)[-1]}' for count,name,*_ in inventory]
        indexes = range(len(names))
        resources.bar([i-.16 for i in indexes], [r[2] for r in inventory], .32, label='CPU')
        cpu_axis.bar([i+.16 for i in indexes], [r[3] for r in inventory], .32, color='tab:orange', label='RAM')
        resources.set(xticks=list(indexes), xticklabels=names, ylabel='CPU (mCPU)')
        cpu_axis.set_ylabel('RAM (MiB)')
        resources.legend(loc='upper left')
        cpu_axis.legend(loc='upper right')
        resources.tick_params(axis='x', labelrotation=30)
    else:
        resources.text(.5,.5,'NOT MEASURED',ha='center',va='center',transform=resources.transAxes)
    resources.set_title('Peak of sampled Spark pod readings')
    latency.plot(counts, [r['p95_ack_to_checkpoint_observed_ms']/1000 for r in data], 'o-')
    latency.set(xlabel='Spark workers', ylabel='Seconds', xticks=counts,
                title='P95 ACK to observed committed offset')
    figure.savefig(args.output, dpi=180)


if __name__ == '__main__':
    main()
