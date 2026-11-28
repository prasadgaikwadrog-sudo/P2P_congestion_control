#!/usr/bin/env python3
"""
plot_congestion.py - Graphical Visualizer for AIMD & Sliding Window
Simulates and plots the live sawtooth evolution of cwnd and ssthresh.
"""

import random
import matplotlib.pyplot as plt

def simulate_aimd(total_rtts=70, loss_probability=0.08, initial_ssthresh=16):
    cwnd = 1.0
    ssthresh = initial_ssthresh
    max_cwnd = 32
    min_cwnd = 1
    
    cwnd_history = []
    ssthresh_history = []
    events = []  # (rtt, type, label)

    for rtt in range(1, total_rtts + 1):
        cwnd_history.append(cwnd)
        ssthresh_history.append(ssthresh)
        
        # Determine if a packet loss occurs in this RTT
        is_packet_loss = (random.random() < loss_probability and rtt > 5) or (cwnd >= max_cwnd)
        
        if is_packet_loss:
            # --- Multiplicative Decrease ---
            old_cwnd = cwnd
            ssthresh = max(2, int(cwnd) // 2)
            cwnd = max(min_cwnd, float(int(cwnd) // 2))
            events.append((rtt, "LOSS", f"Loss! cwnd: {int(old_cwnd)}→{int(cwnd)}"))
        else:
            # --- Additive Increase / Slow Start ---
            if cwnd < ssthresh:
                # Slow Start: doubles per RTT (increases by cwnd each round)
                cwnd = min(max_cwnd, cwnd + 1.0)
            else:
                # Congestion Avoidance: increments by 1 per RTT
                cwnd = min(max_cwnd, cwnd + 0.35)

    return cwnd_history, ssthresh_history, events

def main():
    rtts = 65
    cwnd_hist, ssthresh_hist, events = simulate_aimd(total_rtts=rtts, loss_probability=0.07)
    
    time_axis = list(range(1, rtts + 1))
    
    plt.figure(figsize=(12, 6))
    plt.style.use('seaborn-v0_8-whitegrid' if 'seaborn-v0_8-whitegrid' in plt.style.available else 'default')
    
    # Plot CWND and SSTHRESH
    plt.plot(time_axis, cwnd_hist, label='Congestion Window (cwnd)', color='#1f77b4', linewidth=2.5)
    plt.plot(time_axis, ssthresh_hist, label='Slow Start Threshold (ssthresh)', color='#d62728', linestyle='--', linewidth=1.8)
    
    # Mark packet loss events with red downward arrows
    for rtt, evt_type, label in events:
        plt.annotate(
            'Packet Drop\n(Cut in half)',
            xy=(rtt, cwnd_hist[rtt - 1]),
            xytext=(rtt - 1, cwnd_hist[rtt - 1] + 3),
            arrowprops=dict(facecolor='#d62728', shrink=0.08, width=1.5, headwidth=6),
            fontsize=9,
            fontweight='bold',
            color='#d62728',
            ha='center'
        )

    plt.title('Transport-Layer Congestion Control Dynamics (AIMD Sawtooth Behavior)', fontsize=14, fontweight='bold')
    plt.xlabel('Transmission Round / Time (RTTs)', fontsize=12)
    plt.ylabel('Congestion Window Size (Packets / Chunks)', fontsize=12)
    plt.ylim(0, 35)
    plt.xlim(1, rtts)
    plt.grid(True, linestyle=':', alpha=0.6)
    plt.legend(loc='upper left', fontsize=11, frameon=True)
    
    # Annotate Zones
    plt.text(3, 4, 'Slow Start\n(Exponential)', fontsize=10, color='#2ca02c', fontweight='bold')
    plt.text(12, 13, 'Congestion Avoidance\n(Additive Increase: +1/RTT)', fontsize=10, color='#1f77b4', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

if __name__ == "__main__":
    main()