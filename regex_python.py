
import re
from datetime import datetime

class InvalidDateFormat(Exception):
    pass

class InvalidMonthName(Exception):
    pass


def extract_datetime(dateTimestring):

    dateTimestring = dateTimestring.strip()

    # Format 1: YYYY-MM-DD HH:mm:ss
    # Format 2: YYYY/MM/DD HH:mm:ss
    pattern1 = r'^(\d{4})[-/](\d{1,2})[-/](\d{1,2}) (\d{2}):(\d{2}):(\d{2})$'

    # Format 3: DD Month YYYY HH:mm:ss
    pattern2 = r'^(\d{1,2}) ([A-Za-z]+) (\d{4}) (\d{2}):(\d{2}):(\d{2})$'

    match1 = re.match(pattern1, dateTimestring)

    if match1:
        year, month, day, hour, minute, second = map(int, match1.groups())

    else:
        match2 = re.match(pattern2, dateTimestring)

        if match2:
            day, month_name, year, hour, minute, second = match2.groups()

            months = {
                'january': 1,
                'february': 2,
                'march': 3,
                'april': 4,
                'may': 5,
                'june': 6,
                'july': 7,
                'august': 8,
                'september': 9,
                'october': 10,
                'november': 11,
                'december': 12
            }

            if month_name.lower() not in months:
                raise InvalidMonthName("Invalid month name")

            month = months[month_name.lower()]

            day = int(day)
            year = int(year)
            hour = int(hour)
            minute = int(minute)
            second = int(second)

        else:
            raise InvalidDateFormat("Invalid date and time format")

    # Validate actual date and time values
    try:
        datetime(year, month, day, hour, minute, second)

    except ValueError:
        raise InvalidDateFormat("Invalid date or time values")

    return (
        f"Year: {year}, Month: {month}, Day: {day}, "
        f"Hour: {hour}, Minute: {minute}, Second: {second}"
    )
print(extract_datetime("2026-01-03 10:30:45"))

print(extract_datetime("2026/12/03 10:30:45"))

print(extract_datetime("03 December 2026 10:30:45"))

print(extract_datetime("03 dEcEmBeR 2026 10:30:45"))