#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
plot_metrics.py - Scheduler Metrics Dashboard
Usage: python3 plot_metrics.py /path/to/scheduler_metrics.csv
"""

import sys
import os
import re
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import numpy as np


def safe_numeric(df, cols):
    for c in cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce')
    return df


def create_dashboard(df, output_path):
    numeric_cols = [
        'cpu', 'memory', 'temperature', 'queue', 'latency', 'throughput',
        'power', 'qos', 'dqn_inference_ms', 'exploration_ms', 'exploitation_ms',
        'scheduler_decision_ms', 'total_frames', 'dropped_frames', 'scheduler_queue_len',
        'node1_frames', 'node2_frames', 'node3_frames', 'node1_throughput',
        'node2_throughput', 'node3_throughput', 'avg_inference_latency',
        'policy0_frames', 'policy1_frames', 'policy2_frames', 'policy3_frames',
        'end_to_end_latency_ms', 'fps', 'scheduler_utilization',
        's1_client_to_sched_ms', 's2_sched_decision_ms', 's3_sched_to_compute_ms',
        's4_compute_to_python_ms', 's5_python_decode_ms', 's6_yolo_inference_ms',
        's7_python_to_compute_ms', 's8_compute_to_sched_ms', 's9_sched_to_frontend_ms',
        'node1_gpu', 'node2_gpu', 'node3_gpu'
    ]
    df = safe_numeric(df, numeric_cols)
    df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')

    fig, axes = plt.subplots(4, 3, figsize=(18, 16))
    fig.suptitle('Scheduler Metrics Dashboard', fontsize=16, y=0.98)

    # Get latest values for titles
    last = df.iloc[-1] if len(df) > 0 else df.iloc[0]

    # 1. System: CPU & Memory
    ax = axes[0, 0]
    ax.plot(df['datetime'], df['cpu'], label='CPU %', linewidth=1.2)
    ax.plot(df['datetime'], df['memory'], label='Memory %', linewidth=1.2)
    ax.set_title('System: CPU=%.1f%%, Mem=%.1f%%' % (last['cpu'], last['memory']), fontsize=11)
    ax.legend(loc='center right')
    ax.grid(True)

    # 2. Temperature
    ax = axes[0, 1]
    ax.plot(df['datetime'], df['temperature'], color='tab:red', linewidth=1.2)
    ax.set_title('Temperature: %.1fC' % last['temperature'], fontsize=11)
    ax.grid(True)

    # 3. Power
    ax = axes[0, 2]
    ax.plot(df['datetime'], df['power'], color='tab:green', linewidth=1.2)
    ax.set_title('Power: %.2fW' % last['power'], fontsize=11)
    ax.grid(True)

    # 4. Queue Depth
    ax = axes[1, 0]
    ax.plot(df['datetime'], df['queue'], color='tab:purple', linewidth=1.2)
    ax.axhline(y=30, color='tab:red', linestyle='--', linewidth=1.5, label='Max')
    ax.set_title('Queue Depth: %d' % int(last['queue']), fontsize=11)
    ax.legend(loc='center right')
    ax.grid(True)

    # 5. Latency
    ax = axes[1, 1]
    ax.plot(df['datetime'], df['latency'], color='tab:brown', linewidth=1.2)
    ax.set_title('Latency: %.1fms' % last['latency'], fontsize=11)
    ax.grid(True)

    # 6. Throughput
    ax = axes[1, 2]
    ax.plot(df['datetime'], df['throughput'], color='tab:cyan', linewidth=1.2)
    ax.set_title('Throughput: %.2f fps' % last['throughput'], fontsize=11)
    ax.grid(True)

    # 7. Policy Selection Distribution (Categorical Bar Chart)
    ax = axes[2, 0]
    policy_cols = ['policy0_frames', 'policy1_frames', 'policy2_frames', 'policy3_frames', 'policy4_frames']
    policy_cols = [c for c in policy_cols if c in df.columns and not df[c].isna().all()]
    if 'policy4_frames' in policy_cols and not (pd.to_numeric(df['policy4_frames'], errors='coerce').fillna(0) > 0).any():
        policy_cols.remove('policy4_frames')  # only power-aware runs use sub-policy 4
    title = 'Policy Selection Distribution'
    if policy_cols and df[policy_cols].iloc[-1].sum() > 0:
        policies = df[policy_cols].iloc[-1]
        labels = []
        for p in policies.index:
            m = re.search(r'\d', str(p))
            num = int(m.group()) if m else 0
            labels.append('Policy %d' % num)
        # Two-level RL runs: name the sub-policies the agent chose between
        try:
            import json as _json
            _m = _json.load(open('model.json')) if os.path.exists('model.json') else {}
            if _m.get('type') == 'meta':
                pretty = {'least_loaded': 'LeastLd', 'sed': 'SED', 'sed_shed': 'SED+skip',
                          'energy_first': 'Energy', 'power_balanced': 'PowerBal'}
                labels = ['P%d %s' % (i, pretty.get(n, n)) for i, n in enumerate(_m['sub_policies'])][:len(labels)]
                title = 'Two-level RL: policy chosen (frames)'
        except Exception:
            pass
        colors = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd']
        ax.bar(labels, policies.values, color=colors[:len(labels)], edgecolor='lightgray', width=0.8)
    else:
        # Per-frame policies (SED / RL, -policy 6-8) pick a node per frame, not a sub-policy:
        # show where the frames went instead, plus frames skipped/dropped at the scheduler.
        node_cols = [c for c in ['node1_frames', 'node2_frames', 'node3_frames'] if c in df.columns]
        vals = [float(df[c].iloc[-1]) for c in node_cols]
        labels = [c.replace('_frames', '') for c in node_cols]
        if 'dropped_frames' in df.columns:
            vals.append(float(df['dropped_frames'].iloc[-1]))
            labels.append('skipped/\ndropped')
        colors = ['#1f77b4', '#ff7f0e', '#2ca02c', '#7f7f7f']
        ax.bar(labels, vals, color=colors[:len(vals)], edgecolor='lightgray', width=0.8)
        title = 'Per-frame decisions: frames per node'
    ax.set_title(title, fontsize=11)
    ax.tick_params(axis='x', labelsize=9)
    ax.grid(True)

    # 8. Total vs Dropped Frames
    ax = axes[2, 1]
    ax.plot(df['datetime'], df['total_frames'], label='Total', linewidth=1.5)
    ax.plot(df['datetime'], df['dropped_frames'], label='Dropped', color='tab:red', linewidth=1.5)
    ax.set_title('Frames: Total=%d, Dropped=%d' % (int(last['total_frames']), int(last['dropped_frames'])), fontsize=11)
    ax.legend(loc='upper left')
    ax.grid(True)

    # 9. Frames per Node
    ax = axes[2, 2]
    node_cols = ['node1_frames', 'node2_frames', 'node3_frames']
    node_cols = [c for c in node_cols if c in df.columns]
    for i, col in enumerate(node_cols):
        ax.plot(df['datetime'], df[col], label=col.replace('_frames', ''), linewidth=1.5)
    ax.set_title('Frames per Node', fontsize=11)
    ax.legend(loc='upper left')
    ax.grid(True)

    # 10. GPU Utilization per Node
    ax = axes[3, 0]
    gpu_cols = ['node1_gpu', 'node2_gpu', 'node3_gpu']
    gpu_cols = [c for c in gpu_cols if c in df.columns]
    for col in gpu_cols:
        ax.plot(df['datetime'], df[col], label=col.replace('_gpu', ''), linewidth=1.5)
    ax.set_title('GPU Utilization per Node', fontsize=11)
    ax.legend(loc='upper left')
    ax.grid(True)

    # 11. Throughput per Node
    ax = axes[3, 1]
    tp_cols = ['node1_throughput', 'node2_throughput', 'node3_throughput']
    tp_cols = [c for c in tp_cols if c in df.columns]
    for col in tp_cols:
        ax.plot(df['datetime'], df[col], label=col.replace('_throughput', ''), linewidth=1.5)
    ax.set_title('Throughput per Node (fps)', fontsize=11)
    ax.legend(loc='upper left')
    ax.grid(True)

    # 12. Scheduler Decisions Overhead
    ax = axes[3, 2]
    ax.plot(df['datetime'], df['dqn_inference_ms'], label='DQN Inference', linewidth=1.2)
    ax.plot(df['datetime'], df['scheduler_decision_ms'], label='Sched Decision', linewidth=1.2)
    ax.set_title('Scheduler Decisions Overhead', fontsize=11)
    ax.legend(loc='upper left')
    ax.grid(True)

    # Format time axes cleanly for all plots EXCEPT the Policy Distribution bar chart
    for r in range(4):
        for c in range(3):
            if r == 2 and c == 0:
                continue  # Skip the bar chart
            axes[r, c].xaxis.set_major_formatter(mdates.DateFormatter('%H:%M:%S'))
            axes[r, c].tick_params(axis='x', labelsize=9)

    plt.tight_layout(rect=[0, 0, 1, 0.95])
    plt.savefig(output_path, dpi=150, bbox_inches='tight')
    print('Dashboard saved to: ' + output_path)
    plt.close()


def main():
    if len(sys.argv) < 2:
        print('Usage: python3 plot_metrics.py <path/to/scheduler_metrics.csv>')
        sys.exit(1)

    csv_path = sys.argv[1]
    if not os.path.exists(csv_path):
        print('Error: File not found: ' + csv_path)
        sys.exit(1)

    df = pd.read_csv(csv_path)
    print('Loaded %d rows from %s' % (len(df), csv_path))
    print('Columns: %s' % str(list(df.columns)))

    output_path = os.path.splitext(csv_path)[0] + '_dashboard.png'
    create_dashboard(df, output_path)


if __name__ == '__main__':
    main()