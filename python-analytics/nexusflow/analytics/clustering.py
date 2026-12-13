"""Pure-Python K-Means++ clustering, distance metrics, silhouette score, and elbow helper."""

from __future__ import annotations

import math
import random
from collections import Counter
from typing import Callable, Sequence

from nexusflow.models import ClusterResult


def euclidean_distance(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute Euclidean (L2) distance between two equal-length vectors."""
    if len(a) != len(b):
        raise ValueError(f"Vector dimensions must match: {len(a)} != {len(b)}")
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))


def manhattan_distance(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute Manhattan (L1) distance between two equal-length vectors."""
    if len(a) != len(b):
        raise ValueError(f"Vector dimensions must match: {len(a)} != {len(b)}")
    return sum(abs(x - y) for x, y in zip(a, b))


def cosine_distance(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute Cosine distance (1 - cosine_similarity) in [0, 2]."""
    if len(a) != len(b):
        raise ValueError(f"Vector dimensions must match: {len(a)} != {len(b)}")
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 1.0 if (norm_a != norm_b) else 0.0
    sim = max(-1.0, min(1.0, dot / (norm_a * norm_b)))
    return 1.0 - sim


def get_distance_fn(metric: str) -> Callable[[Sequence[float], Sequence[float]], float]:
    """Return distance function by name ('euclidean', 'manhattan', 'cosine')."""
    mapping = {
        "euclidean": euclidean_distance,
        "manhattan": manhattan_distance,
        "cosine": cosine_distance,
    }
    if metric not in mapping:
        raise ValueError(f"Unsupported distance metric {metric!r}; expected one of {sorted(mapping)}")
    return mapping[metric]


def standardize_features(points: Sequence[Sequence[float]]) -> list[list[float]]:
    """Z-score standardize each feature column to zero mean and unit variance."""
    if not points:
        return []
    dims = len(points[0])
    n = len(points)
    means = [sum(p[d] for p in points) / n for d in range(dims)]
    stds = []
    for d in range(dims):
        var = sum((p[d] - means[d]) ** 2 for p in points) / n
        stds.append(math.sqrt(var) if var > 0 else 1.0)
    return [[(p[d] - means[d]) / stds[d] for d in range(dims)] for p in points]


def minmax_scale_features(points: Sequence[Sequence[float]]) -> list[list[float]]:
    """Scale each feature column into [0, 1]."""
    if not points:
        return []
    dims = len(points[0])
    mins = [min(p[d] for p in points) for d in range(dims)]
    maxs = [max(p[d] for p in points) for d in range(dims)]
    spans = [(maxs[d] - mins[d]) if maxs[d] > mins[d] else 1.0 for d in range(dims)]
    return [[(p[d] - mins[d]) / spans[d] for d in range(dims)] for p in points]


def kmeans_plus_plus_init(
    points: Sequence[Sequence[float]],
    k: int,
    dist_fn: Callable[[Sequence[float], Sequence[float]], float],
    rng: random.Random,
) -> list[list[float]]:
    """Initialize k centroids using the K-Means++ probabilistic D^2 weighting algorithm."""
    n = len(points)
    if k <= 0 or k > n:
        raise ValueError(f"k must be in [1, {n}], got {k}")

    first_idx = rng.randrange(n)
    centroids: list[list[float]] = [list(points[first_idx])]
    min_sq_dists = [dist_fn(p, centroids[0]) ** 2 for p in points]

    for _ in range(1, k):
        total_weight = sum(min_sq_dists)
        if total_weight <= 0.0:
            # All remaining points are identical to existing centroids
            chosen = rng.randrange(n)
        else:
            target = rng.random() * total_weight
            cumulative = 0.0
            chosen = n - 1
            for idx, w in enumerate(min_sq_dists):
                cumulative += w
                if cumulative >= target:
                    chosen = idx
                    break
        new_centroid = list(points[chosen])
        centroids.append(new_centroid)
        for idx, p in enumerate(points):
            d2 = dist_fn(p, new_centroid) ** 2
            if d2 < min_sq_dists[idx]:
                min_sq_dists[idx] = d2

    return centroids


def silhouette_score(
    points: Sequence[Sequence[float]],
    assignments: Sequence[int],
    metric: str = "euclidean",
    max_samples: int = 1000,
    seed: int = 42,
) -> float:
    """Compute mean silhouette coefficient in [-1, 1] across all points (or sample)."""
    n = len(points)
    if n < 2 or len(set(assignments)) < 2:
        return 0.0
    dist_fn = get_distance_fn(metric)

    if n > max_samples:
        rng = random.Random(seed)
        indices = sorted(rng.sample(range(n), max_samples))
    else:
        indices = list(range(n))

    clusters: dict[int, list[int]] = {}
    for idx in indices:
        clusters.setdefault(assignments[idx], []).append(idx)

    if len(clusters) < 2:
        return 0.0

    scores: list[float] = []
    for i in indices:
        own_cluster = assignments[i]
        own_members = clusters[own_cluster]
        if len(own_members) <= 1:
            scores.append(0.0)
            continue

        a_i = sum(dist_fn(points[i], points[j]) for j in own_members if j != i) / (len(own_members) - 1)
        b_i = float("inf")
        for cid, members in clusters.items():
            if cid == own_cluster or not members:
                continue
            mean_d = sum(dist_fn(points[i], points[j]) for j in members) / len(members)
            if mean_d < b_i:
                b_i = mean_d

        denom = max(a_i, b_i)
        s_i = ((b_i - a_i) / denom) if denom > 0.0 else 0.0
        scores.append(s_i)

    return sum(scores) / len(scores) if scores else 0.0


def kmeans_fit(
    points: Sequence[Sequence[float]],
    k: int,
    metric: str = "euclidean",
    max_iter: int = 100,
    tol: float = 1e-4,
    seed: int = 42,
    scale: bool = False,
    feature_names: list[str] | None = None,
) -> ClusterResult:
    """Fit K-Means++ clustering on a sequence of numeric feature vectors."""
    if not points:
        raise ValueError("Cannot cluster empty dataset")
    dims = len(points[0])
    if any(len(p) != dims for p in points):
        raise ValueError("All feature vectors must have identical dimensionality")
    if k < 1 or k > len(points):
        raise ValueError(f"k must be between 1 and {len(points)}, got {k}")

    data = standardize_features(points) if scale else [list(map(float, p)) for p in points]
    dist_fn = get_distance_fn(metric)
    rng = random.Random(seed)

    centroids = kmeans_plus_plus_init(data, k, dist_fn, rng)
    assignments = [0] * len(data)
    converged = False
    iterations = 0

    for it in range(1, max_iter + 1):
        iterations = it
        # Assignment step
        for idx, pt in enumerate(data):
            best_c = 0
            best_d = dist_fn(pt, centroids[0])
            for c_idx in range(1, k):
                d = dist_fn(pt, centroids[c_idx])
                if d < best_d:
                    best_d = d
                    best_c = c_idx
            assignments[idx] = best_c

        # Update step
        new_centroids: list[list[float]] = []
        max_shift = 0.0
        for c_idx in range(k):
            members = [data[i] for i, a in enumerate(assignments) if a == c_idx]
            if not members:
                # Re-seed empty cluster to farthest point from current centroids
                farthest_idx = max(
                    range(len(data)),
                    key=lambda i: dist_fn(data[i], centroids[assignments[i]]),
                )
                updated = list(data[farthest_idx])
            else:
                updated = [
                    sum(m[d] for m in members) / len(members)
                    for d in range(dims)
                ]
            shift = dist_fn(centroids[c_idx], updated)
            if shift > max_shift:
                max_shift = shift
            new_centroids.append(updated)

        centroids = new_centroids
        if max_shift <= tol:
            converged = True
            break

    inertia = sum(
        dist_fn(data[i], centroids[assignments[i]]) ** 2
        for i in range(len(data))
    )
    sil = silhouette_score(data, assignments, metric=metric, seed=seed)
    counts = dict(sorted(Counter(assignments).items()))

    return ClusterResult(
        k=k,
        metric=metric,
        assignments=assignments,
        centroids=centroids,
        inertia=inertia,
        silhouette_score=sil,
        iterations=iterations,
        converged=converged,
        cluster_sizes=counts,
        feature_names=feature_names or [f"f{i}" for i in range(dims)],
    )


def elbow_method(
    points: Sequence[Sequence[float]],
    k_range: Sequence[int] | None = None,
    metric: str = "euclidean",
    scale: bool = False,
    seed: int = 42,
) -> dict[str, object]:
    """Evaluate K-Means++ across k_range and suggest an optimal k via curvature."""
    n = len(points)
    if n < 2:
        raise ValueError("Elbow method requires at least 2 points")
    ks = list(k_range) if k_range is not None else list(range(1, min(8, n) + 1))
    ks = [k for k in ks if 1 <= k <= n]
    if not ks:
        raise ValueError("No valid k values in k_range")

    scores: list[dict[str, float]] = []
    results: dict[int, ClusterResult] = {}
    for k in ks:
        res = kmeans_fit(points, k=k, metric=metric, scale=scale, seed=seed)
        results[k] = res
        scores.append(
            {
                "k": float(k),
                "inertia": round(res.inertia, 6),
                "silhouette": round(res.silhouette_score, 6),
            }
        )

    # Suggest k using maximum second-difference of inertia, or best silhouette if < 3 ks
    if len(scores) >= 3:
        best_k = int(scores[1]["k"])
        best_curv = -float("inf")
        for i in range(1, len(scores) - 1):
            curv = scores[i - 1]["inertia"] - 2.0 * scores[i]["inertia"] + scores[i + 1]["inertia"]
            if curv > best_curv:
                best_curv = curv
                best_k = int(scores[i]["k"])
    else:
        best_entry = max(scores, key=lambda s: s["silhouette"])
        best_k = int(best_entry["k"])

    best_result = results[best_k]
    best_result.elbow_scores = scores
    return {
        "suggested_k": best_k,
        "scores": scores,
        "best_result": best_result,
    }
