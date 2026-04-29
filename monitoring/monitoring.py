"""
Monitoring and Logging System for GFS
"""

import logging
import time
import json
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
from datetime import datetime
from collections import defaultdict

logger = logging.getLogger(__name__)


@dataclass
class Metric:
    """A single metric"""
    name: str
    value: float
    timestamp: float
    tags: Dict[str, str] = None


class MetricsCollector:
    """Collects and stores metrics"""
    
    def __init__(self):
        self.metrics: List[Metric] = []
        self.metrics_lock = __import__('threading').RLock()
        self.max_metrics = 10000
    
    def record(self, name: str, value: float, tags: Optional[Dict[str, str]] = None):
        """Record a metric"""
        with self.metrics_lock:
            metric = Metric(
                name=name,
                value=value,
                timestamp=time.time(),
                tags=tags or {}
            )
            self.metrics.append(metric)
            
            # Keep only recent metrics
            if len(self.metrics) > self.max_metrics:
                self.metrics = self.metrics[-self.max_metrics:]
    
    def get_metrics(self, name: Optional[str] = None, 
                   start_time: Optional[float] = None,
                   end_time: Optional[float] = None) -> List[Metric]:
        """Get metrics with optional filtering"""
        with self.metrics_lock:
            metrics = self.metrics
            
            if name:
                metrics = [m for m in metrics if m.name == name]
            
            if start_time:
                metrics = [m for m in metrics if m.timestamp >= start_time]
            
            if end_time:
                metrics = [m for m in metrics if m.timestamp <= end_time]
            
            return metrics
    
    def get_statistics(self, name: str) -> Dict:
        """Get statistics for a metric"""
        metrics = self.get_metrics(name)
        if not metrics:
            return {}
        
        values = [m.value for m in metrics]
        return {
            'count': len(values),
            'min': min(values),
            'max': max(values),
            'avg': sum(values) / len(values),
            'sum': sum(values)
        }


class GFSMonitor:
    """Main monitoring system for GFS"""
    
    def __init__(self):
        self.metrics = MetricsCollector()
        self.logger = self._setup_logger()
        self.start_time = time.time()
    
    def _setup_logger(self) -> logging.Logger:
        """Setup structured logging"""
        logger = logging.getLogger('gfs')
        logger.setLevel(logging.INFO)
        
        # File handler
        file_handler = logging.FileHandler('logs/gfs.log')
        file_handler.setLevel(logging.INFO)
        
        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.WARNING)
        
        # Formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)
        
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)
        
        return logger
    
    def record_operation(self, operation: str, duration: float, 
                        success: bool, **tags):
        """Record an operation"""
        self.metrics.record(
            f"operation.{operation}",
            duration,
            tags={**tags, 'success': str(success)}
        )
        
        self.logger.info(
            f"Operation {operation} completed in {duration:.3f}s, "
            f"success={success}"
        )
    
    def record_chunk_operation(self, operation: str, chunk_handle: int,
                              bytes_transferred: int, duration: float):
        """Record a chunk operation"""
        self.metrics.record(
            f"chunk.{operation}",
            duration,
            tags={
                'chunk_handle': str(chunk_handle),
                'bytes': str(bytes_transferred)
            }
        )
        
        throughput = bytes_transferred / duration if duration > 0 else 0
        self.metrics.record(
            f"chunk.{operation}.throughput",
            throughput,
            tags={'chunk_handle': str(chunk_handle)}
        )
    
    def record_master_operation(self, operation: str, duration: float):
        """Record a master operation"""
        self.metrics.record(
            f"master.{operation}",
            duration
        )
    
    def record_replication(self, chunk_handle: int, source: str, target: str,
                          duration: float, success: bool):
        """Record a replication operation"""
        self.metrics.record(
            "replication.operation",
            duration,
            tags={
                'chunk_handle': str(chunk_handle),
                'source': source,
                'target': target,
                'success': str(success)
            }
        )
    
    def record_heartbeat(self, server_id: str, chunks_count: int, 
                        free_space: int):
        """Record a heartbeat"""
        self.metrics.record(
            "heartbeat.received",
            time.time(),
            tags={
                'server_id': server_id,
                'chunks': str(chunks_count),
                'free_space': str(free_space)
            }
        )
    
    def get_health_status(self) -> Dict:
        """Get overall health status"""
        uptime = time.time() - self.start_time
        
        # Get recent operation success rate
        recent_ops = self.metrics.get_metrics(
            start_time=time.time() - 60  # Last minute
        )
        
        success_count = sum(1 for m in recent_ops 
                          if m.tags.get('success') == 'True')
        total_count = len(recent_ops)
        success_rate = success_count / total_count if total_count > 0 else 1.0
        
        return {
            'uptime': uptime,
            'success_rate': success_rate,
            'total_operations': total_count,
            'timestamp': time.time()
        }
    
    def export_metrics(self, format: str = 'json') -> str:
        """Export metrics in specified format"""
        metrics = self.metrics.metrics
        
        if format == 'json':
            return json.dumps([asdict(m) for m in metrics], indent=2)
        elif format == 'prometheus':
            # Prometheus format
            lines = []
            for metric in metrics:
                tags_str = ','.join(f'{k}="{v}"' for k, v in metric.tags.items())
                lines.append(f'{metric.name}{{{tags_str}}} {metric.value} {int(metric.timestamp * 1000)}')
            return '\n'.join(lines)
        else:
            return str(metrics)


# Global monitor instance
_monitor: Optional[GFSMonitor] = None


def get_monitor() -> GFSMonitor:
    """Get global monitor instance"""
    global _monitor
    if _monitor is None:
        _monitor = GFSMonitor()
    return _monitor

