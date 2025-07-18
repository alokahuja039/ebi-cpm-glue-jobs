import logging
from datetime import datetime, timedelta, timezone
from typing import List

from dateutil.relativedelta import relativedelta
from dateutil.rrule import rrule

DEFAULT_DATE_FORMAT_YYYY_MM_DD = "%Y-%m-%d"


def today_less_n(n, format_date=None):
    """
    It returns today's date less than n days.

    Parameters
    ----------
    n : int
        number of days to be reduced from today's date
    format_date : str
        format of returned date

    Returns
    ----------
    dt: Any
        return today's date less than n days (Today-n).
        If format_date=None then datetime object.
        If format_date!=None then string object.
    """
    date_now = datetime.now(timezone.utc)
    date_subtract = date_now - timedelta(hours=6)
    inicio = date_subtract.date()
    finicial = inicio - relativedelta(days=n)
    logging.info(finicial)
    logging.info(type(finicial))
    if format_date is None:
        dt = datetime.strptime(str(finicial), "%Y-%m-%d")
        return dt
    dt_str = finicial.strftime(format_date)
    return dt_str


def get_dates_from_range(start_dt: str, end_dt: str, frequency, input_format, output_format=None,
                         ) -> List[str]:
    """
    Creates a dates' list from start and end dates.


    Parameters
    ----------
    start_dt : str
        start date of the range
    end_dt : str
        end date of the range
    frequency : Any
        freq must be one of YEARLY, MONTHLY, WEEKLY, DAILY
    input_format : str
        date format of the start and end dates
    output_format : str
        date format of the returned dates

    Returns
    -------
    dates: List
        dates from start and end dates
        If format_date=None then List[datetime] .
        If format_date!=None then List[str].
    """
    start_date = datetime.strptime(start_dt, input_format)
    end_date = datetime.strptime(end_dt, input_format)
    if output_format is None:
        dates = [dt for dt in rrule(
            frequency, dtstart=start_date, until=end_date)]
    else:
        dates = [dt.strftime(output_format) for dt in rrule(
            frequency, dtstart=start_date, until=end_date)]
    return dates


def get_date_now(format_date):
    """
    Generate the mexico city date now.


    Parameters
    ----------
    format_date : str
        date format of returned date

    Returns
    -------
    date_string: str
        date string format of returned date
    """
    date_now = datetime.now(timezone.utc)
    date_subtract = date_now - timedelta(hours=6)
    date_string = date_subtract.strftime(format_date)
    return date_string


def get_date_now_default(format_date):
    """
    Generate server date now.


    Parameters
    ----------
    format_date : str
        date format of returned date

    Returns
    -------
    date_string: str
        date string format of returned date
    """
    date_now = datetime.now()
    date_string = date_now.strftime(format_date)
    return date_string


def get_date_t_1(format_date):
    """
    Generate server mexico city date less 1 day.


    Parameters
    ----------
    format_date : str
        date format of returned date

    Returns
    -------
    date_string: str
        date string format of returned date
    """
    date_now = datetime.now(timezone.utc)
    date_subtract = date_now - timedelta(days=1, hours=6)
    date_string = date_subtract.strftime(format_date)
    return date_string
