const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const html=fs.readFileSync(process.argv[2],'utf8');
const script=html.match(/<script>([\s\S]*?)<\/script>/i);
assert(script,'Missing script');
const ids=[...html.matchAll(/\bid=["']([^"']+)["']/g)].map(m=>m[1]);
const els=Object.fromEntries(ids.map(id=>[id,{textContent:''}]));
let interval=0;
const document={getElementById:id=>els[id]||null,querySelectorAll:()=>[]};
vm.runInNewContext(script[1],{document,Intl,Date,setInterval:(cb,ms)=>{interval=ms;}},{timeout:2000});
for(const id of ['clock-hanoi','clock-london','clock-newyork','clock-tokyo'])assert.match(els[id].textContent,/\d{1,2}:\d{2}:\d{2}/,id);
assert.equal(interval,1000);assert.equal([...html.matchAll(/<input\b[^>]*type=["']checkbox["']/gi)].length,3);
console.log('PASS: 4 live clock values, 1-second interval, 3 checkbox tasks');

