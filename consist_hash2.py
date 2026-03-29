#!/usr/bin/env python3
"""consist_hash2 - Consistent hashing ring with virtual nodes and replication."""
import hashlib, bisect, sys, argparse, json, math

class ConsistentHash:
    def __init__(self, vnodes=150, replicas=3):
        self.vnodes = vnodes; self.replicas = replicas
        self.ring = []; self.ring_map = {}; self.nodes = set()

    def _hash(self, key):
        return int(hashlib.sha256(key.encode()).hexdigest(), 16)

    def add_node(self, node):
        self.nodes.add(node)
        for i in range(self.vnodes):
            h = self._hash(f"{node}:{i}")
            bisect.insort(self.ring, h)
            self.ring_map[h] = node

    def remove_node(self, node):
        self.nodes.discard(node)
        to_remove = []
        for h, n in list(self.ring_map.items()):
            if n == node:
                to_remove.append(h)
                del self.ring_map[h]
        for h in to_remove:
            idx = bisect.bisect_left(self.ring, h)
            if idx < len(self.ring) and self.ring[idx] == h:
                self.ring.pop(idx)

    def get_node(self, key):
        if not self.ring: return None
        h = self._hash(key)
        idx = bisect.bisect_right(self.ring, h) % len(self.ring)
        return self.ring_map[self.ring[idx]]

    def get_nodes(self, key, n=None):
        n = n or self.replicas
        if not self.ring: return []
        h = self._hash(key)
        idx = bisect.bisect_right(self.ring, h) % len(self.ring)
        result = []
        seen = set()
        for i in range(len(self.ring)):
            node = self.ring_map[self.ring[(idx + i) % len(self.ring)]]
            if node not in seen:
                seen.add(node); result.append(node)
            if len(result) >= n: break
        return result

    def load_distribution(self, num_keys=10000):
        counts = {n: 0 for n in self.nodes}
        for i in range(num_keys):
            node = self.get_node(f"key_{i}")
            if node: counts[node] += 1
        ideal = num_keys / len(self.nodes) if self.nodes else 0
        stats = {}
        for n, c in counts.items():
            dev = ((c - ideal) / ideal * 100) if ideal else 0
            stats[n] = {"count": c, "pct": c/num_keys*100, "deviation": f"{dev:+.1f}%"}
        stddev = math.sqrt(sum((c - ideal)**2 for c in counts.values()) / len(counts)) if counts else 0
        return {"distribution": stats, "ideal": ideal, "stddev": round(stddev, 1)}

def main():
    p = argparse.ArgumentParser(description="Consistent hashing ring")
    p.add_argument("-v", "--vnodes", type=int, default=150)
    p.add_argument("-r", "--replicas", type=int, default=3)
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    ring = ConsistentHash(args.vnodes, args.replicas)
    if args.demo:
        for i in range(5):
            ring.add_node(f"server-{i}")
        print("Replicas for 'user:123':", ring.get_nodes("user:123"))
        print("Load:", json.dumps(ring.load_distribution(10000), indent=2))
        ring.remove_node("server-2")
        print("
After removing server-2:")
        print("Replicas for 'user:123':", ring.get_nodes("user:123"))
        print("Load:", json.dumps(ring.load_distribution(10000), indent=2))
    else:
        p.print_help()

if __name__ == "__main__":
    main()
