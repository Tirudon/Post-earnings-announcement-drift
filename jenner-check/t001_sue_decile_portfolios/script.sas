/* Mock stand-in for the "temp" view built from CRSP returns (permno, event-day count, sue1, exret, lagmcap) */
data temp;
  call streaminit(7);
  do permno=1 to 20;
    sue1=(permno-10.5)/100;
    do count=0 to 4;
      rdq1='02feb1975'd;
      exret=round(sue1*0.05*(count+1)+(rand('uniform')-0.5)/100,0.0001);
      lagmcap=100+permno*10+count;
      output;
    end;
  end;
run;

/*Create 10 ranks, and re assign the ranks on each count (i.e. new day)*/
proc sort data=temp out=peadrets nodupkey; by count permno rdq1;run;
proc rank data=peadrets out=peadrets groups=10;
  by count; var sue1;
  ranks sue1r;
run;

/*form portfolios based on SUEs*/
proc sort data=peadrets (where=(not missing(sue1))) out=peadsue1; by count sue1r;run;

/*calculate market cap weighted average return for each sue-rank (sue1r) on each day (count) */ 
proc means data=peadsue1 noprint;
  by count sue1r;
  var exret; weight lagmcap;
  output out=peadsue1port mean=/autoname;
run; 
proc transpose data=peadsue1port out=peadsue1port;
  by count; id sue1r;
  var exret_mean;
run;
/*label the portfolios (lowest rank as the most negative return portfolio)*/ 
data peadsue1port; set peadsue1port ;
   if count=0 then do;
  _0=0;_1=0;_2=0;_3=0;_4=0;_5=0;_6=0;_7=0;_8=0;_9=0;end;
  label
  _0='Rets of Most negative SUE port' _1='Rets of SUE Portfolio #2'
  _2='Rets of SUE Portfolio #3'   _3='Rets of SUE Portfolio #4'
  _4='Rets of SUE Portfolio #5'   _5='Rets of SUE Portfolio #6'
  _6='Rets of SUE Portfolio #7'   _7='Rets of SUE Portfolio #8'
  _8='Rets of SUE Portfolio #9'   
  _9='Rets of most positive SUE port';
   drop _name_;
run;
proc print data=peadsue1port; run;
