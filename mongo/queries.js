// Run with: docker compose exec -T mongodb mongosh tiktok_reviews < mongo/queries.js
// (or paste each aggregation into MongoDB Compass -> Aggregations tab)

// 1. Top 5 most frequently occurring comments
print("\n--- Top 5 frequent comments ---");
printjson(
  db.reviews
    .aggregate([
      { $group: { _id: "$content", count: { $sum: 1 } } },
      { $sort: { count: -1 } },
      { $limit: 5 },
    ])
    .toArray()
);

// 2. All entries where "content" is shorter than 5 characters
print("\n--- Entries where content length < 5 ---");
printjson(
  db.reviews
    .aggregate([{ $match: { $expr: { $lt: [{ $strLenCP: "$content" }, 5] } } }])
    .toArray()
);

// 3. Average rating per day (grouped key is a real Date/timestamp)
print("\n--- Average rating per day ---");
printjson(
  db.reviews
    .aggregate([
      {
        $group: {
          _id: { $dateTrunc: { date: "$created_date", unit: "day" } },
          avgRating: { $avg: "$rating" },
        },
      },
      { $sort: { _id: 1 } },
    ])
    .toArray()
);
