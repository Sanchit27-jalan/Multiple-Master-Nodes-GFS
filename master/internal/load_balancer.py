"""
Read Load Balancing to Secondary Masters
"""

import logging
import random
import time
from typing import List, Optional, Dict

logger = logging.getLogger(__name__)


class LoadBalancer:
    """Load balancer for distributing read requests to secondary masters"""
    
    def __init__(self, primary_master_addr: str, secondary_masters: List[str]):
        self.primary = primary_master_addr
        self.secondaries = secondary_masters
        self.master_loads: Dict[str, float] = {}  # master_addr -> load (requests/sec)
        self.master_latencies: Dict[str, List[float]] = {}  # master_addr -> recent latencies
        self.request_counts: Dict[str, int] = {}  # master_addr -> request count
        self.last_update: Dict[str, float] = {}  # master_addr -> last update time
        self.lock = __import__('threading').RLock()
    
    def select_master(self, prefer_secondary: bool = True) -> str:
        """Select a master for read request"""
        with self.lock:
            if not self.secondaries or not prefer_secondary:
                return self.primary
            
            # Get available masters (exclude unhealthy ones)
            available = self._get_healthy_masters()
            
            if not available:
                return self.primary
            
            # Select based on load (least loaded first)
            if available:
                selected = min(available, key=lambda m: self.master_loads.get(m, 0.0))
                self._update_request_count(selected)
                return selected
            
            return self.primary
    
    def _get_healthy_masters(self) -> List[str]:
        """Get list of healthy secondary masters"""
        healthy = []
        now = time.time()
        
        for master in self.secondaries:
            # Check if master is responsive (has recent updates)
            last_update = self.last_update.get(master, 0)
            if now - last_update < 30.0:  # Consider healthy if updated in last 30s
                healthy.append(master)
        
        return healthy
    
    def _update_request_count(self, master_addr: str):
        """Update request count for a master"""
        now = time.time()
        self.request_counts[master_addr] = self.request_counts.get(master_addr, 0) + 1
        
        # Calculate load (requests per second)
        if master_addr in self.last_update:
            time_diff = now - self.last_update[master_addr]
            if time_diff > 0:
                self.master_loads[master_addr] = self.request_counts[master_addr] / time_diff
        
        self.last_update[master_addr] = now
    
    def update_latency(self, master_addr: str, latency: float):
        """Update latency measurement for a master"""
        with self.lock:
            if master_addr not in self.master_latencies:
                self.master_latencies[master_addr] = []
            
            latencies = self.master_latencies[master_addr]
            latencies.append(latency)
            
            # Keep only last 100 measurements
            if len(latencies) > 100:
                latencies.pop(0)
    
    def get_average_latency(self, master_addr: str) -> float:
        """Get average latency for a master"""
        with self.lock:
            latencies = self.master_latencies.get(master_addr, [])
            if not latencies:
                return 0.0
            return sum(latencies) / len(latencies)
    
    def get_master_stats(self) -> Dict[str, Dict]:
        """Get statistics for all masters"""
        with self.lock:
            stats = {}
            for master in [self.primary] + self.secondaries:
                stats[master] = {
                    'load': self.master_loads.get(master, 0.0),
                    'request_count': self.request_counts.get(master, 0),
                    'avg_latency': self.get_average_latency(master),
                    'healthy': master in self._get_healthy_masters() or master == self.primary
                }
            return stats

