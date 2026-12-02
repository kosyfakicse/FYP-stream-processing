## System

The user never selects `text`. The system reads the sentence and keeps one row for each different hashtag. A hashtag is a word that starts with `#`. The number on that row is how many times that same hashtag appears in that one sentence.

| sentence | what the system keeps | what the user can select |
|---|---|---|
| `Just arrived at #HKUST` | one row, hashtag `HKUST`, quantity 1 | `HKUST` |
| `Just arrived at #HKUST #HKUST` | still one row, hashtag `HKUST`, quantity 2 | `HKUST` |
| `Just arrived at #HKUST for #LECTURE` | two rows: `HKUST` quantity 1, and `LECTURE` quantity 1 | `HKUST` or `LECTURE` |
| `Just arrived on HKUST` | no row, because there is no `#` | nothing |

---

## demo_tweet

This is the small practice file. A new user starts here. The file has three columns only:

| column | what the user should picture |
|---|---|
| `user_id` | who wrote the tweet. This becomes "Select Source User" |
| `text` | the sentence. The user never selects this |
| `timestamp` | when it was posted. This becomes the time window |

Example run. The real demo window is 60 seconds. Two tweets inside the same minute share one window. A tweet in the next minute opens the next window.

| user_id | text | timestamp |
|---|---|---|
| Alice | `Hi #AI` | 2026-11-05 10:00:10 |
| Bob | `#AI is cool #DATA` | 2026-11-05 10:00:20 |
| Alice | `Learning #AI` | 2026-11-05 10:01:05 |

Window 1 is 10:00:00–10:01:00. It holds the 10:00:10 and 10:00:20 tweets. Window 2 is 10:01:00–10:02:00. It holds the 10:01:05 tweet.

| query | what the user selects | what the page shows |
|---|---|---|
| Backward | Hashtag `AI`, Window 1 | Total Count 2. Alice 50%, Bob 50% |
| Forward | User `Alice` | Impacted Windows 2. Total Attributed Volume 2. AI in Window 1 weight 0.5, AI in Window 2 weight 1.0 |
| Temporal | Hashtag `AI` | Window 1: 2. Window 2: 1 |
| Flow | the whole run | Alice → AI: 2. Bob → AI: 1. Bob → DATA: 1 |
| Versioning | Hashtag `AI`, Window 1 and Window 2 | Counts 2 and 1. Net Change −1. Alice 0.5 → 1.0. Bob 0.5 → 0.0 |

### Backward

The user asks who produced one hashtag in one time window, and what share each person has.

Input:

- `hashtag` — select box "Filter by Hashtag". The user chooses the tag.
- `timestamp` — select box "Select Output ID (Window)". The user chooses the time window.

Output:

- `user_id` — contributor table, bar chart, and donut chart. This is who posted it.
- `output_count` — metric "Total Count". This is how many times the tag appeared.
- `weight` — bar chart, donut chart "Attribution Weight Share", and contributor table. This is each person's share of the total.

### Forward

The user picks one person and sees every hashtag and window that person affected.

Input:

- `user_id` — select box "Select Source User". The user chooses the person.

Output:

- `user_id` — the chosen person in the result table
- `hashtag` — which tag that person affected
- `timestamp` — which window
- `output_count` — how large that window is
- `weight` — that person's share of the window
- impacted window count — metric "Impacted Windows"
- sum of this user's counts — metric "Total Attributed Volume"

### Temporal

The user picks one hashtag and sees whether its volume rises or falls across windows.

Input:

- `hashtag` — select box "Select Hashtag"

Output:

- `timestamp` — trend chart x-axis and the "Window Breakdown" table. This is when.
- `output_count` — trend chart y-axis and the "Window Breakdown" table. This is how many.

### Flow

The user sees which person feeds which hashtag, and can hide the small paths.

Input:

- `user_id` — left side of the flow chart. The person.
- `hashtag` — right side of the flow chart. The tag.
- minimum quantity — slider "Minimum Flow Quantity". The user sets how large a path must be to stay on screen.

Output:

- `user_id` — flow chart and flow table column "source_vertex"
- `hashtag` — flow chart and flow table column "target_vertex"
- `quantity` — flow chart edge size and flow table column "total_quantity"

### Versioning

The user picks one hashtag and two windows, then sees who gained or lost share.

Input:

- `hashtag` — select box "Select Hashtag"
- `timestamp` — select boxes "Window 1" and "Window 2" for comparison

Output:

- `user_id` — comparison bar chart and difference table. Who changed.
- `output_count` — metrics "Window 1" and "Window 2". The two totals.
- `weight` — comparison bar chart and difference table. Each person's share in the two windows.
- `delta_count` — metric "Net Change". Window 2 minus window 1.

---

## twitter_x

Real X posts. The user does not read the long list of columns. They use the account (`user_posted`), the day (`date_posted`), and one hashtag from the `hashtags` column. That column is already a list, such as `AI, DATA`. The system does not read `description`, so a `#` word written only in the post text is ignored. The counting rule is the same as demo_tweet: one hashtag is one choice, the same hashtag repeated raises the quantity, two different hashtags are two choices, and an empty `hashtags` value is not shown.

`id`, `user_posted`, `name`, `description`, `date_posted`, `photos`, `videos`, `url`, `quoted_post`, `tagged_users`, `replies`, `reposts`, `likes`, `views`, `external_url`, `hashtags`, `followers`, `biography`, `posts_count`, `profile_image_link`, `following`, `is_verified`, `quotes`, `bookmarks`, `parent_post_details`

Only `user_posted`, `date_posted`, and `hashtag` reach the dashboard. `hashtags` is the raw list. The user selects one `hashtag` from it. The other columns are not shown.

Example posts. Each day is one window.

| user_posted | date_posted | hashtags |
|---|---|---|
| @alice | 2026-11-01 | AI, DATA |
| @bob | 2026-11-01 | AI |
| @alice | 2026-11-02 | AI |

| query | what the user selects | what the page shows |
|---|---|---|
| Backward | Hashtag `AI`, day 2026-11-01 | Total Count 2. @alice 50%, @bob 50% |
| Forward | Account `@alice` | Impacted Windows 2. Total Attributed Volume 2. AI on 11-01 weight 0.5, AI on 11-02 weight 1.0 |
| Temporal | Hashtag `AI` | 2026-11-01: 2. 2026-11-02: 1 |
| Flow | the whole run | @alice → AI: 2. @bob → AI: 1. @alice → DATA: 1 |
| Versioning | Hashtag `AI`, 11-01 and 11-02 | Net Change −1. @alice 0.5 → 1.0. @bob 0.5 → 0.0 |

### Backward

The user asks which accounts produced one hashtag on one day, and what share each account has.

Input:

- `hashtag` — select box "Filter by Hashtag". The user chooses the tag.
- `date_posted` — select box "Select Output ID (Window)". The user chooses the day.

Output:

- `user_posted` — contributor table, bar chart, and donut chart. This is the account.
- `output_count` — metric "Total Count". How many times the tag was posted that day.
- `weight` — bar chart, donut chart, and contributor table. Each account's share.

### Forward

The user picks one account and sees every hashtag and day that account affected.

Input:

- `user_posted` — select box "Select Source User". The user chooses the account.

Output:

- `user_posted` — the chosen account in the result table
- `hashtag` — which tag that account affected
- `date_posted` — which day
- `output_count` — how large that day is
- `weight` — that account's share of the day
- impacted window count — metric "Impacted Windows"
- sum of this account's counts — metric "Total Attributed Volume"

### Temporal

The user picks one hashtag and sees how often it was posted from day to day.

Input:

- `hashtag` — select box "Select Hashtag"

Output:

- `date_posted` — trend chart and "Window Breakdown" table. The day.
- `output_count` — trend chart and "Window Breakdown" table. Posts that day.

### Flow

The user sees which account feeds which hashtag, and can hide the small paths.

Input:

- `user_posted` — left side of the flow chart. The account.
- `hashtag` — right side of the flow chart. The tag.
- minimum quantity — slider "Minimum Flow Quantity"

Output:

- `user_posted` — flow chart and flow table "source_vertex"
- `hashtag` — flow chart and flow table "target_vertex"
- `quantity` — flow chart and flow table "total_quantity". How many times that account used that tag.

### Versioning

The user picks one hashtag and two days, then sees which accounts gained or lost share.

Input:

- `hashtag` — select box "Select Hashtag"
- `date_posted` — select boxes "Window 1" and "Window 2" for comparison

Output:

- `user_posted` — comparison bar chart and difference table
- `output_count` — metrics "Window 1" and "Window 2"
- `weight` — comparison bar chart and difference table
- `delta_count` — metric "Net Change"

---

## nyc_taxi

June yellow-taxi trips. The planned window is one day, 86400 seconds, the same length as twitter_x. A trip's `tpep_pickup_datetime` decides which day it belongs to. Two trips on 2026-06-01 share one window. A trip on 2026-06-02 opens the next window. The user picks a payment type and sees which pickup zones produced those trips. The page still says "Hashtag" and "User" until the labels are changed. The counting rule is the same as demo_tweet: payment type takes the place of hashtag, and pickup zone takes the place of user.

`VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `RatecodeID`, `store_and_fwd_flag`, `PULocationID`, `DOLocationID`, `payment_type`, `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee`, `request_source`

Only `PULocationID`, `payment_type`, `tpep_pickup_datetime`, and `total_amount` are shown. The other columns are not used. Counts below are trip counts. A day with no trips of the selected payment type is not a window, so the example gives Card a trip on both days.

Example posts. Each day is one window.

| PULocationID | payment_type | tpep_pickup_datetime | total_amount |
|---|---|---|---|
| Zone_1 | Card | 2026-06-01 | 25.0 |
| Zone_2 | Card | 2026-06-01 | 30.0 |
| Zone_1 | Card | 2026-06-02 | 15.0 |
| Zone_1 | Cash | 2026-06-02 | 10.0 |

| query | what the user selects | what the page shows |
|---|---|---|
| Backward | Payment `Card`, day 2026-06-01 | Total Count 2. Zone_1 50%, Zone_2 50% |
| Forward | Zone `Zone_1` | Impacted Windows 3. Total Attributed Volume 3. Card on 06-01 weight 0.5, Card on 06-02 weight 1.0, Cash on 06-02 weight 1.0 |
| Temporal | Payment `Card` | 2026-06-01: 2. 2026-06-02: 1 |
| Flow | the whole run, by trip count | Zone_1 → Card: 2. Zone_2 → Card: 1. Zone_1 → Cash: 1 |
| Versioning | Payment `Card`, 06-01 and 06-02 | Counts 2 and 1. Net Change −1. Zone_1 0.5 → 1.0. Zone_2 0.5 → 0.0 |

### Backward

The user asks which pickup zones produced one payment type on one day, and what share each zone has.

Input:

- `payment_type` — select box "Filter by Hashtag". The user chooses card, cash, or another payment type.
- `tpep_pickup_datetime` — select box "Select Output ID (Window)". The user chooses the day.

Output:

- `PULocationID` — contributor table, bar chart, and donut chart. This is the pickup zone.
- `output_count` — metric "Total Count". How many trips.
- `weight` — bar chart, donut chart, and contributor table. Each zone's share.

### Forward

The user picks one pickup zone and sees every payment type and day that zone affected.

Input:

- `PULocationID` — select box "Select Source User". The user chooses the zone.

Output:

- `PULocationID` — the chosen zone in the result table
- `payment_type` — which payment type that zone affected
- `tpep_pickup_datetime` — which day
- `output_count` — how many trips that day
- `weight` — that zone's share
- impacted window count — metric "Impacted Windows"
- sum of this zone's counts — metric "Total Attributed Volume"

### Temporal

The user picks one payment type and sees how the number of trips changes across the month.

Input:

- `payment_type` — select box "Select Hashtag"

Output:

- `tpep_pickup_datetime` — trend chart and "Window Breakdown" table. The day.
- `output_count` — trend chart and "Window Breakdown" table. Trips that day.

### Flow

The user sees which pickup zone feeds which payment type. The size of a path can be trip count or money.

Input:

- `PULocationID` — left side of the flow chart. The zone.
- `payment_type` — right side of the flow chart. The payment type.
- `total_amount` — the money drawn on each edge when the user looks at dollars instead of trip counts
- minimum quantity — slider "Minimum Flow Quantity"

Output:

- `PULocationID` — flow chart and flow table "source_vertex"
- `payment_type` — flow chart and flow table "target_vertex"
- `total_amount` — flow chart and flow table "total_quantity"

### Versioning

The user picks one payment type and two days, then sees which zones gained or lost share.

Input:

- `payment_type` — select box "Select Hashtag"
- `tpep_pickup_datetime` — select boxes "Window 1 (Baseline)" and "Window 2 (Comparison)"

Output:

- `PULocationID` — comparison bar chart and difference table
- `output_count` — metrics "Window 1" and "Window 2"
- `weight` — comparison bar chart and difference table
- `delta_count` — metric "Net Change"

---

## Nexmark

Nexmark is how this system is measured. It generates auction events — people, auctions, and bids — instead of reading a csv. Our pipeline then does the same two jobs it does for tweets: move the events through, and count who contributed to each result in a time window.

We use only Q0 and Q5 because they form a clean pair for measuring the cost of our provenance.
Q0 (Pass through) is the empty pipeline. Bids, auctions, and people go in and come out unchanged. It has no windows and no attribution. We use it as the baseline: it shows how much time and space it costs just to move events through the system before any provenance work starts. A user does not open Q0 to ask “who contributed.”
Q5 (Hot items) is the only Nexmark query that fits our provenance pages. It aggregates bids per auction inside time windows. On the dashboard, “Hashtag” means the auction and “User” means the bidder. “Total Count” is how many bids that auction received in the window. Backward, Forward, Temporal, Flow, and Versioning all work on this result the same way they work on tweet hashtags.

The overhead of our provenance is Q5's time and space minus Q0's time and space. Q0 has nothing for a user to explore. Q5 opens the same five pages as the tweets. The labels still say Hashtag and User. Here, Hashtag means the auction and User means the bidder.

Example bids for the five provenance pages. `t1` and `t2` are two windows.

| bidder | auction | dateTime |
|---|---|---|
| Lee | 42 | t1 |
| Kim | 42 | t1 |
| Lee | 42 | t2 |

| query | what the user selects | what the page shows |
|---|---|---|
| Backward | Auction `42`, window `t1` | Total Count 2. Lee 50%, Kim 50% |
| Forward | Bidder `Lee` | Impacted Windows 2. Total Attributed Volume 2. Auction 42 at t1 weight 0.5, Auction 42 at t2 weight 1.0 |
| Temporal | Auction `42` | t1: 2. t2: 1 |
| Flow | the whole run | Lee → 42: 2. Kim → 42: 1 |
| Versioning | Auction `42`, t1 and t2 | Counts 2 and 1. Net Change −1. Lee 0.5 → 1.0. Kim 0.5 → 0.0 |

`id`, `name`, `emailAddress`, `creditCard`, `city`, `state`, `seller`, `itemName`, `description`, `initialBid`, `reserve`, `expires`, `category`, `bidder`, `auction`, `price`, `dateTime`, `extra`

### Q0 Pass through
This is the empty pipeline. Bids, auctions, and people go in and come out unchanged.
Our system uses it as the baseline: how much it costs to move events through before any window or attribution starts. A new user does not open this page to ask who contributed. The number it gives is runtime and space.

Input: `id`, `name`, `emailAddress`, `creditCard`, `city`, `state`, `seller`, `itemName`, `description`, `initialBid`, `reserve`, `expires`, `category`, `bidder`, `auction`, `price`, `dateTime`, `extra`

Output: the same columns. No provenance chart.

### Q5 Hot items
This is the only Nexmark question the provenance pages use. A new user reads it the same way as a tweet hashtag. "Filter by Hashtag" is the auction. "Select Source User" is the bidder. "Total Count" is how many bids that auction received in the chosen time window. Backward, Forward, Temporal, Flow, and Versioning all read that result.

Input:

- `auction` — will be the select box "Filter by Hashtag". The user chooses the auction.
- `dateTime` — will be "Select Output ID (Window)". The user chooses the time window.
- `bidder` — will be "Select Source User". The user chooses who bid.

Output:

- `bidder` — contributor table, bar chart, and donut chart. Who bid.
- `auction` — the result being explained, also the trend chart category.
- `bid_count` — metric "Total Count" and the trend chart. How many bids.
- `weight` — each bidder's share of that count.
