# Requirements:
# 1. Group events by user.
# 2. Sort each user's events by timestamp.
# 3. Start a new session when the gap between consecutive events is greater than 30 minutes.
# 4. Calculate session start time.
# 5. Calculate session end time.
# 6. Calculate event count per session.
# 7. Count purchases per session.
# 8. Calculate session duration in minutes.
# Bonus: Calculate the percentage of sessions containing at least one purchase.
# Expected structure:

# {
#     1: [
#         {
#             "session_id": 1,
#             "start_time": "...",
#             "end_time": "...",
#             "event_count": 2,
#             "purchase_count": 0,
#             "duration_minutes": 10
#         }
#     ]
# }

from datetime import datetime
events = [
    {"user_id": 1, "event_time": "2026-11-20 10:10:00", "event": "LOGIN"},
    {"user_id": 1, "event_time": "2026-11-20 10:00:00", "event": "CLICK"},
    {"user_id": 1, "event_time": "2026-11-20 10:50:00", "event": "PURCHASE"},
    {"user_id": 1, "event_time": "2026-11-20 11:00:00", "event": "LOGOUT"},
    {"user_id": 2, "event_time": "2026-11-20 10:00:00", "event": "LOGIN"},
    {"user_id": 2, "event_time": "2026-11-20 10:20:00", "event": "CLICK"},
    {"user_id": 2, "event_time": "2026-11-20 11:00:00", "event": "PURCHASE"}
]
di={}
for event in events:
    di.setdefault(event["user_id"],[]).append(event)

for user_id,user_events in di.items():
    user_events.sort(
            key=lambda x: datetime.strptime(
                x["event_time"], "%Y-%m-%d %H:%M:%S"
            )
        )
    sessions=[]
    session_id=0
    new_session=False
    for event in user_events:
        current_time=datetime.strptime(event["event_time"],"%Y-%m-%d %H:%M:%S")
        if not sessions:
            new_session=True
        else:
            previous_time = datetime.strptime(
                sessions[-1]["end_time"], "%Y-%m-%d %H:%M:%S"
            )

            gap = (current_time - previous_time).total_seconds() / 60

            new_session = gap > 30

        if new_session:
            session_id+=1
            sessions.append({
                "session_id": session_id,
                "start_time": event["event_time"],
                "end_time": event["event_time"],
                "event_count": 0,
                "purchase_count": 0,
                "duration_minutes": 0
            })
        current_session=sessions[-1]
        current_session["end_time"]=event["event_time"]
        current_session["event_count"]+=1

        if event["event"]=="PURCHASE":
            current_session["purchase_count"]+=1
        start = datetime.strptime(
            current_session["start_time"], "%Y-%m-%d %H:%M:%S"
        )
        current_session["duration_minutes"] = (
            current_time - start
        ).total_seconds() / 60

    di[user_id] = sessions
total_sessions = sum(len(sessions) for sessions in di.values())

purchase_sessions = sum(
    1
    for sessions in di.values()
    for session in sessions
    if session["purchase_count"] > 0
)

percentage = (
    round(purchase_sessions / total_sessions * 100, 2)
    if total_sessions else 0
)

print("Sessions:", di)
print("Purchase session percentage:", percentage)

    
#     session=0
#     for i in range(0,len(user_events)):
#         if i==0:
#             # user_events[i]["event_start_time"]=user_events[i]["event_end_time"]
#             user_events[i]["gap"]=0
#             user_events[i]["session"]=session
#         else:
#             diff=(datetime.strptime(user_events[i]["event_end_time"],"%Y-%m-%d %H:%M:%S")-datetime.strptime(user_events[i-1]["event_end_time"],"%Y-%m-%d %H:%M:%S")).total_seconds()/60
#             if diff>30:
#                 session+=1
#             # user_events[i]["event_start_time"]=user_events[i-1]["event_end_time"]
#             user_events[i]["gap"]=diff
#             user_events[i]["session"]=session

#     user_events=di[user_id]
#     new_di={}
#     # session_start_time=user_events[0]["event_end_time"]
#     # session_end_time=user_events[0]["event_end_time"]
#     event_count=0
#     # print('\n'*3)
#     # print(session_start_time,'\n',session_end_time)
#     for i in user_events:
#         session_start_time=i["event_end_time"]
#         session_end_time=i["event_end_time"]
#         if (datetime.strptime(i["event_end_time"],"%Y-%m-%d %H:%M:%S"))<(datetime.strptime(session_start_time,"%Y-%m-%d %H:%M:%S")):
#             session_start_time=i["event_end_time"]
#         if (datetime.strptime(i["event_end_time"],"%Y-%m-%d %H:%M:%S"))>(datetime.strptime(session_end_time,"%Y-%m-%d %H:%M:%S")):
#             session_end_time=i["event_end_time"]
                    
#         if i["session"] not in new_di:
#              new_di[i["session"]]={
#                   "session_id": i["session"],
#                   "start_time": session_start_time,
#                   "end_time": session_end_time,
#                   "event_count": 1,
#                   "purchase_count": 0,
#                   "duration_minutes": 0
#                   }
#         else:
#             if (datetime.strptime(session_start_time,"%Y-%m-%d %H:%M:%S")) >(datetime.strptime( new_di[i["session"]]["start_time"],"%Y-%m-%d %H:%M:%S")):
#                 session_start_time=new_di[i["session"]]["start_time"]
#             if (datetime.strptime(session_end_time,"%Y-%m-%d %H:%M:%S")) < (datetime.strptime( new_di[i["session"]]["end_time"],"%Y-%m-%d %H:%M:%S")):
#                             session_end_time=new_di[i["session"]]["end_time"]
#             event_count=new_di[i["session"]]["event_count"]+1
#             new_di[i["session"]]={
#                               "session_id": i["session"],
#                               "start_time": session_start_time,
#                               "end_time": session_end_time,
#                               "event_count": event_count,
#                               "purchase_count": 0,
#                               "duration_minutes": 0
#                               }
#     di[user_id]=new_di
#     # duration=((datetime.strptime(session_start_time,"%Y-%m-%d %H:%M:%S"))-(datetime.strptime(session_end_time,"%Y-%m-%d %H:%M:%S")))/60
# print(di)

