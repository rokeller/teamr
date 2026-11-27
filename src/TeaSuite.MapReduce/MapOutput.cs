namespace TeaSuite.MapReduce;

public readonly record struct MapOutput<TKey, TValue>(TKey Key, TValue Value);
