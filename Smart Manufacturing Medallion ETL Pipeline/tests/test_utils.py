import pandas as pd
from src.common.utils import clean_text,parse_num,parse_bool,safe_div,stable_hash

def test_clean_text(): assert clean_text(pd.Series([" cnc ","",None]),"NA","upper").tolist()==["CNC","NA","NA"]
def test_num(): assert parse_num(pd.Series(["10","$20.5","bad",""]),0).tolist()==[10.0,20.5,0.0,0.0]
def test_bool(): assert parse_bool(pd.Series(["Y","No","TRUE","0"])).tolist()==[True,False,True,False]
def test_div(): assert safe_div(pd.Series([10,3]),pd.Series([2,0])).tolist()==[5.0,0.0]
def test_hash(): assert stable_hash("MC1","Active")==stable_hash("MC1","Active")
