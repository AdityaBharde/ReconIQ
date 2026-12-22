-- Optional Oracle Free exercise. Run in an empty practice schema with SQL*Plus.
create or replace procedure check_posting(
  p_tx in number, p_settlement in number, p_book in number, p_result out varchar2
) is
begin
  p_result := case
    when p_tx is null then 'MISSING_TRANSACTION'
    when p_settlement is null and p_book is null then 'MISSING_BOTH'
    when p_settlement is null then 'MISSING_SETTLEMENT'
    when p_book is null then 'MISSING_LEDGER'
    when p_tx <> p_settlement or p_tx <> p_book then 'MISMATCH'
    else 'OK' end;
end;
/
declare
  result varchar2(30);
  procedure verify(a number,b number,c number,expected varchar2) is
  begin
    check_posting(a,b,c,result);
    if result is null or result <> expected then
      raise_application_error(-20001,'Unexpected classification');
    end if;
  end;
begin
  verify(1,1,1,'OK');
  verify(1,1.01,1,'MISMATCH');
  verify(1,1,null,'MISSING_LEDGER');
  verify(1,null,null,'MISSING_BOTH');
  verify(null,1,1,'MISSING_TRANSACTION');
  verify(1,null,1,'MISSING_SETTLEMENT');
end;
/
