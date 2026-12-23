from holidays import country_holidays


KOREAN_HOLIDAYS = country_holidays("KR")


def is_non_business_day(day):
    return day.weekday() >= 5 or day in KOREAN_HOLIDAYS
