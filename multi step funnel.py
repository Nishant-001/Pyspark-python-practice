# Driver code — solve the logic inside count_funnel()

import pandas as pd

# Sample data from the question
data = [
    (1, "page_view",   "2023-01-01 10:00:00"),
    (2, "page_view",   "2023-01-01 10:05:00"),
    (3, "page_view",   "2023-01-01 10:10:00"),
    (4, "page_view",   "2023-01-01 10:15:00"),
    (5, "page_view",   "2023-01-01 10:20:00"),

    (1, "add_to_cart", "2023-01-01 10:30:00"),
    (2, "add_to_cart", "2023-01-01 10:35:00"),
    (3, "add_to_cart", "2023-01-01 10:40:00"),
    (4, "add_to_cart", "2023-01-01 10:45:00"),

    (1, "checkout",    "2023-01-01 11:00:00"),
    
    (1, "purchase",    "2023-01-01 11:30:00"),
    (2, "purchase",    "2023-01-01 11:35:00"),
]

user_events = pd.DataFrame(
    data,
    columns=["user_id", "event_name", "event_time"]
)

user_events["event_time"] = pd.to_datetime(user_events["event_time"])

# ============================================================
# YOUR SOLUTION
# ============================================================


def count_funnel(user_events):

    steps = ["page_view", "add_to_cart", "checkout", "purchase"]

    df = user_events.copy()
    df["event_time"] = pd.to_datetime(df["event_time"])
    df = df.sort_values(["user_id", "event_time"])

    # Store the number of distinct users reaching each step
    users_reached = []

    for user_id, user_df in df.groupby("user_id"):

        completed_steps = []
        last_time = None

        for step in steps:
            events = user_df[user_df["event_name"] == step]

            # Find the first occurrence after the previous step
            if last_time is not None:
                events = events[events["event_time"] > last_time]

            if events.empty:
                break

            event_time = events["event_time"].min()
            completed_steps.append(step)
            last_time = event_time

        users_reached.append(set(completed_steps))

    counts = {
        step: sum(step in completed for completed in users_reached)
        for step in steps
    }

    result = []

    for i, step in enumerate(steps):
        current_users = counts[step]

        if i == 0:
            dropoff_rate = 0.0
        else:
            previous_users = counts[steps[i - 1]]
            dropoff_rate = (
                (previous_users - current_users) / previous_users * 100
                if previous_users > 0 else 0.0
            )

        result.append({
            "step": step,
            "users_reached": current_users,
            "dropoff_rate": round(dropoff_rate, 2)
        })

    return pd.DataFrame(result)



# ============================================================
# TEST
# ============================================================

result = count_funnel(user_events)

print(result)