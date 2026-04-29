"""
Performance Analysis Tools and Visualization
"""

import json
import time
from typing import Dict, List
import matplotlib
matplotlib.use('Agg')  # Non-interactive backend
import matplotlib.pyplot as plt
import numpy as np

from monitoring.monitoring import MetricsCollector, get_monitor


class PerformanceAnalyzer:
    """Analyzes performance metrics and generates visualizations"""
    
    def __init__(self, metrics_collector: MetricsCollector):
        self.metrics = metrics_collector
    
    def analyze_throughput(self, operation: str, time_window: float = 300) -> Dict:
        """Analyze throughput for an operation"""
        end_time = time.time()
        start_time = end_time - time_window
        
        metrics = self.metrics.get_metrics(
            name=f"operation.{operation}",
            start_time=start_time,
            end_time=end_time
        )
        
        if not metrics:
            return {'throughput': 0, 'count': 0}
        
        # Calculate throughput (operations per second)
        time_span = end_time - start_time
        throughput = len(metrics) / time_span if time_span > 0 else 0
        
        return {
            'throughput': throughput,
            'count': len(metrics),
            'time_window': time_window
        }
    
    def analyze_latency(self, operation: str, time_window: float = 300) -> Dict:
        """Analyze latency for an operation"""
        end_time = time.time()
        start_time = end_time - time_window
        
        metrics = self.metrics.get_metrics(
            name=f"operation.{operation}",
            start_time=start_time,
            end_time=end_time
        )
        
        if not metrics:
            return {'avg_latency': 0, 'p50': 0, 'p95': 0, 'p99': 0}
        
        latencies = [m.value for m in metrics]
        latencies.sort()
        
        return {
            'avg_latency': sum(latencies) / len(latencies),
            'min_latency': min(latencies),
            'max_latency': max(latencies),
            'p50': latencies[len(latencies) // 2],
            'p95': latencies[int(len(latencies) * 0.95)],
            'p99': latencies[int(len(latencies) * 0.99)]
        }
    
    def plot_throughput_over_time(self, operation: str, output_file: str,
                                  time_window: float = 300, bucket_size: float = 10):
        """Plot throughput over time"""
        end_time = time.time()
        start_time = end_time - time_window
        
        metrics = self.metrics.get_metrics(
            name=f"operation.{operation}",
            start_time=start_time,
            end_time=end_time
        )
        
        if not metrics:
            return
        
        # Bucket metrics by time
        buckets = defaultdict(int)
        for metric in metrics:
            bucket = int((metric.timestamp - start_time) / bucket_size)
            buckets[bucket] += 1
        
        # Convert to lists
        times = sorted(buckets.keys())
        counts = [buckets[t] for t in times]
        throughputs = [c / bucket_size for c in counts]  # ops per second
        
        # Plot
        plt.figure(figsize=(10, 6))
        plt.plot([start_time + t * bucket_size for t in times], throughputs)
        plt.xlabel('Time')
        plt.ylabel('Throughput (ops/sec)')
        plt.title(f'Throughput Over Time: {operation}')
        plt.grid(True)
        plt.savefig(output_file)
        plt.close()
    
    def plot_latency_distribution(self, operation: str, output_file: str,
                                  time_window: float = 300):
        """Plot latency distribution"""
        end_time = time.time()
        start_time = end_time - time_window
        
        metrics = self.metrics.get_metrics(
            name=f"operation.{operation}",
            start_time=start_time,
            end_time=end_time
        )
        
        if not metrics:
            return
        
        latencies = [m.value * 1000 for m in metrics]  # Convert to ms
        
        # Plot histogram
        plt.figure(figsize=(10, 6))
        plt.hist(latencies, bins=50, edgecolor='black')
        plt.xlabel('Latency (ms)')
        plt.ylabel('Frequency')
        plt.title(f'Latency Distribution: {operation}')
        plt.grid(True)
        plt.savefig(output_file)
        plt.close()
    
    def plot_operation_comparison(self, operations: List[str], output_file: str,
                                 time_window: float = 300):
        """Compare multiple operations"""
        end_time = time.time()
        start_time = end_time - time_window
        
        data = {}
        for operation in operations:
            metrics = self.metrics.get_metrics(
                name=f"operation.{operation}",
                start_time=start_time,
                end_time=end_time
            )
            if metrics:
                latencies = [m.value * 1000 for m in metrics]  # ms
                data[operation] = {
                    'avg': sum(latencies) / len(latencies),
                    'p95': sorted(latencies)[int(len(latencies) * 0.95)],
                    'count': len(latencies)
                }
        
        if not data:
            return
        
        # Plot bar chart
        operations_list = list(data.keys())
        avg_latencies = [data[op]['avg'] for op in operations_list]
        p95_latencies = [data[op]['p95'] for op in operations_list]
        
        x = np.arange(len(operations_list))
        width = 0.35
        
        fig, ax = plt.subplots(figsize=(10, 6))
        ax.bar(x - width/2, avg_latencies, width, label='Average', alpha=0.8)
        ax.bar(x + width/2, p95_latencies, width, label='P95', alpha=0.8)
        
        ax.set_xlabel('Operation')
        ax.set_ylabel('Latency (ms)')
        ax.set_title('Operation Latency Comparison')
        ax.set_xticks(x)
        ax.set_xticklabels(operations_list)
        ax.legend()
        ax.grid(True, alpha=0.3)
        
        plt.tight_layout()
        plt.savefig(output_file)
        plt.close()
    
    def generate_report(self, output_file: str, time_window: float = 300):
        """Generate comprehensive performance report"""
        end_time = time.time()
        start_time = end_time - time_window
        
        operations = ['CreateFile', 'ReadFile', 'WriteFile', 'RecordAppend']
        
        report = {
            'time_window': time_window,
            'start_time': start_time,
            'end_time': end_time,
            'operations': {}
        }
        
        for operation in operations:
            throughput = self.analyze_throughput(operation, time_window)
            latency = self.analyze_latency(operation, time_window)
            
            report['operations'][operation] = {
                'throughput': throughput,
                'latency': latency
            }
        
        # Overall statistics
        all_metrics = self.metrics.get_metrics(
            start_time=start_time,
            end_time=end_time
        )
        report['total_operations'] = len(all_metrics)
        report['success_rate'] = sum(
            1 for m in all_metrics 
            if m.tags.get('success') == 'True'
        ) / len(all_metrics) if all_metrics else 0
        
        # Save report
        with open(output_file, 'w') as f:
            json.dump(report, f, indent=2)
        
        return report


def generate_performance_report(output_dir: str = "reports"):
    """Generate all performance reports and visualizations"""
    import os
    os.makedirs(output_dir, exist_ok=True)
    
    monitor = get_monitor()
    analyzer = PerformanceAnalyzer(monitor.metrics)
    
    # Generate plots
    operations = ['ReadFile', 'WriteFile', 'RecordAppend']
    for op in operations:
        analyzer.plot_throughput_over_time(
            op, f"{output_dir}/throughput_{op.lower()}.png"
        )
        analyzer.plot_latency_distribution(
            op, f"{output_dir}/latency_{op.lower()}.png"
        )
    
    # Comparison plot
    analyzer.plot_operation_comparison(
        operations, f"{output_dir}/operation_comparison.png"
    )
    
    # Generate report
    report = analyzer.generate_report(f"{output_dir}/performance_report.json")
    
    print(f"Performance reports generated in {output_dir}/")
    return report


if __name__ == '__main__':
    generate_performance_report()

