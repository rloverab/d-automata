# src/dautomata/filters/_stats.py
import math
from collections import Counter

def prefix_counts(data, word_length: int = 3):
    """Reproduce los bits de ShannonEntropyStrategy sobre signal.data."""
    q = [t.quote for t in data]
    nz = [b - a for a, b in zip(q, q[1:]) if b != a]
    if len(nz) < word_length + 8:
        return None
    bits = "".join("1" if d > 0 else "0" for d in nz)
    c = Counter(bits[i:i + word_length] for i in range(len(bits) - word_length + 1))
    pre = bits[-(word_length - 1):]
    return c.get(pre + "1", 0), c.get(pre + "0", 0)

def wilson_lower_bound(k: int, n: int, z: float = 1.64, prior_alpha: float = 0.5) -> float:
    """Cota inferior Wilson con pseudo-conteos Jeffreys. Sin scipy."""
    if n <= 0:
        return 0.0
    k += prior_alpha; n += 2 * prior_alpha
    p = k / n; d = 1 + z * z / n
    return (p + z * z / (2 * n) - z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))) / d