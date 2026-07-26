import { fileURLToPath } from 'url';
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';


const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const HTML_FILE = path.join(__dirname, 'carbon_assessment_gemini.html');

const PORT = process.env.PORT || 3000;
const GEMINI_API_KEY = process.env.GEMINI_API_KEY;
const MODEL = process.env.GEMINI_MODEL || 'gemini-3-flash-preview';

if (!GEMINI_API_KEY) {
  console.error('ไม่พบ GEMINI_API_KEY');
  console.error('Windows: set GEMINI_API_KEY=คีย์ของคุณ');
  process.exit(1);
}

const ROOT = process.cwd();
const MIME = {
  '.html':'text/html; charset=utf-8',
  '.js':'text/javascript; charset=utf-8',
  '.css':'text/css; charset=utf-8'
};
const allowedKeys = [
  'diesel_l','petrol_l','lpg_kg','ng_kg','wood_kg',
  'kwh','solar_kwh','water_m3','waste_kg',
  'pickup_km','pickup_in_km','pickup_out_km','truck6_km','truck10_km',
  'coffee_wet_kg','coffee_dry_kg'
];

// ===== Carbon Track realtime state =====
const liveClients = new Map();
let activeAI = 0;
let queuedAI = 0;
let aiStatus = 'ready'; // ready | processing | waiting | offline
let aiRetryUntil = 0;
let aiLastError = '';
let aiLock = Promise.resolve();

function retrySeconds(){
  return Math.max(0, Math.ceil((aiRetryUntil - Date.now()) / 1000));
}
function statusPayload(){
  const wait = retrySeconds();
  if(aiStatus === 'waiting' && wait <= 0){
    aiStatus = activeAI > 0 ? 'processing' : 'ready';
    aiRetryUntil = 0;
    aiLastError = '';
  }
  return {
    online: liveClients.size,
    queue: queuedAI,
    ai: aiStatus,
    retryAfter: retrySeconds(),
    error: aiLastError,
    model: MODEL,
    time: Date.now()
  };
}
function broadcastStatus(){
  const payload = `data: ${JSON.stringify(statusPayload())}\n\n`;
  for(const [id,res] of liveClients){
    try{ res.write(payload); }
    catch{ liveClients.delete(id); }
  }
}
function setAIStatus(status,error=''){
  aiStatus = status;
  aiLastError = error;
  broadcastStatus();
}
function parseRetrySeconds(data){
  const msg = String(data?.error?.message || '');
  const m = msg.match(/retry(?:\s+in)?\s+([0-9.]+)s/i) || msg.match(/Please retry in ([0-9.]+)s/i);
  if(m) return Math.max(1,Math.ceil(Number(m[1])));
  const details = data?.error?.details || [];
  for(const d of details){
    const delay = d?.retryDelay || d?.metadata?.retryDelay;
    const dm = String(delay || '').match(/([0-9.]+)s/);
    if(dm) return Math.max(1,Math.ceil(Number(dm[1])));
  }
  return 60;
}
async function withAIQueue(task){
  queuedAI++;
  broadcastStatus();
  let release;
  const previous = aiLock;
  aiLock = new Promise(r=>{ release=r; });
  await previous;
  queuedAI = Math.max(0,queuedAI-1);
  activeAI++;
  if(aiStatus !== 'waiting') setAIStatus('processing');
  else broadcastStatus();
  try{ return await task(); }
  finally{
    activeAI = Math.max(0,activeAI-1);
    release();
    if(aiStatus === 'processing') setAIStatus(activeAI ? 'processing' : 'ready');
    else broadcastStatus();
  }
}
setInterval(broadcastStatus,1000);

function send(res,status,data,type='application/json; charset=utf-8'){
  res.writeHead(status,{
    'Content-Type':type,
    'Cache-Control':'no-store',
    'Access-Control-Allow-Origin':'*'
  });
  res.end(type.startsWith('application/json') ? JSON.stringify(data) : data);
}

function readBody(req){
  return new Promise((resolve,reject)=>{
    let b='';
    req.on('data',c=>{
      b += c;
      if (b.length > 20_000_000) {
        reject(new Error('รูปภาพใหญ่เกินไป'));
        req.destroy();
      }
    });
    req.on('end',()=>resolve(b));
    req.on('error',reject);
  });
}

function imageParts(dataUrl){
  const m = /^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/.exec(dataUrl || '');
  if(!m) throw new Error('รูปภาพไม่ถูกต้อง');
  return { mimeType:m[1], data:m[2] };
}

function extractText(data){
  const parts = data?.candidates?.[0]?.content?.parts || [];
  return parts.map(p=>p.text || '').join('').trim();
}

const server = http.createServer(async (req,res)=>{
  const pathname = (req.url || '/').split('?')[0];

  if(req.method === 'GET' && pathname === '/api/status'){
    return send(res,200,statusPayload());
  }

  if(req.method === 'GET' && pathname === '/api/live'){
    res.writeHead(200,{
      'Content-Type':'text/event-stream; charset=utf-8',
      'Cache-Control':'no-cache, no-transform',
      'Connection':'keep-alive',
      'Access-Control-Allow-Origin':'*'
    });
    const id = `${Date.now()}-${Math.random().toString(36).slice(2)}`;
    liveClients.set(id,res);
    res.write(`data: ${JSON.stringify(statusPayload())}\n\n`);
    broadcastStatus();
    const keepAlive=setInterval(()=>{ try{res.write(': ping\n\n');}catch{} },20000);
    req.on('close',()=>{
      clearInterval(keepAlive);
      liveClients.delete(id);
      broadcastStatus();
    });
    return;
  }

  if(req.method === 'OPTIONS'){
    res.writeHead(204,{
      'Access-Control-Allow-Origin':'*',
      'Access-Control-Allow-Headers':'Content-Type',
      'Access-Control-Allow-Methods':'POST,GET,OPTIONS'
    });
    return res.end();
  }

  if(req.method === 'GET' && req.url === '/api/health'){
    return send(res,200,{ok:true,provider:'Google Gemini',model:MODEL});
  }

  if(req.method === 'POST' && req.url === '/api/read-carbon-document'){
    try{
      const {image,docType} = JSON.parse(await readBody(req));
      const img = imageParts(image);

      const prompt = `คุณเป็น AI Vision สำหรับระบบ Carbon Footprint โรงแปรรูปกาแฟ
ประเภทเอกสารที่ผู้ใช้เลือก: ${docType || 'general'}

ก่อนอ่านตัวเลข ให้ตรวจสอบก่อนว่าเอกสาร/ภาพนี้เกี่ยวข้องกับระบบ Carbon Footprint โรงแปรรูปกาแฟหรือไม่
เอกสารที่ยอมรับ เช่น บิลค่าไฟ บิลน้ำ บิลน้ำมัน/เชื้อเพลิง ใบชั่งกาแฟ เอกสารขนส่ง ใบเสร็จวัตถุดิบ/ของเสีย หรือเอกสารที่มีข้อมูลกิจกรรมซึ่งใช้คำนวณ Scope 1-3
ถ้าเป็นเอกสารไม่เกี่ยวข้อง เช่น ใบเสร็จอาหาร เสื้อผ้า ของใช้ทั่วไป รูปคน รูปสัตว์ รูปวิว หรือเอกสารที่ไม่มีข้อมูลสำหรับ Carbon Assessment:
- ตั้ง relevant=false
- fields ต้องเป็น []
- ใส่ reject_reason เป็นภาษาไทยสั้น ๆ ว่าเอกสารนี้ไม่เกี่ยวข้องกับ Carbon Assessment และควรอัปโหลดเอกสารประเภทใด
ห้ามพยายามนำยอดเงินหรือเลขอื่นจากเอกสารที่ไม่เกี่ยวข้องมาเป็นค่าคาร์บอน

ถ้าเกี่ยวข้อง ให้ตั้ง relevant=true แล้วอ่านข้อมูลจากภาพโดยใช้บริบทของเอกสาร ไม่ใช่ OCR อย่างเดียว
ดึงเฉพาะค่าที่มองเห็นและมีหลักฐานในภาพ ห้ามเดาตัวเลข
ถ้าไม่มั่นใจให้ละเว้น field นั้น
อย่าสับสน "ยอดเงิน/บาท" กับปริมาณ เช่น kWh, ลิตร, kg, m3 หรือ km
วันที่ให้คืนเป็น YYYY-MM-DD ถ้าอ่านได้

สำคัญมาก: ประเภทเอกสารที่ผู้ใช้เลือกเป็นเพียงคำใบ้ ไม่ใช่เงื่อนไขตัดทิ้ง
ให้ตรวจภาพจริงและดึงข้อมูล Carbon ที่พบ แม้ชื่อ/รูปแบบเอกสารจะแตกต่างกัน

กฎการอ่านที่ต้องใช้:
- บิลค่าไฟ: คำว่า "หน่วย", "จำนวนหน่วย", "พลังงานไฟฟ้า", "หน่วยที่ใช้", "kWh" ให้ถือเป็น kwh
  ถ้ามีเลขมิเตอร์ครั้งก่อน/ครั้งหลังและไม่มียอดหน่วย ให้คำนวณ kWh = ครั้งหลัง - ครั้งก่อน เมื่อเห็นตัวเลขทั้งสองชัดเจน
- บิลน้ำ: m³, ลบ.ม., หน่วยน้ำ ให้ map เป็น water_m3
- บิลน้ำมัน: ให้หาปริมาณ "ลิตร" ของดีเซล/เบนซิน/แก๊สโซฮอล์ ไม่ใช้ยอดเงินบาท
- LPG: ถ้าเอกสารระบุกิโลกรัม/กก. ให้ map เป็น lpg_kg
- ใบชั่งกาแฟ: น้ำหนักสุทธิ/Net Weight/กก. ให้ map เป็น coffee_wet_kg หรือ coffee_dry_kg ตามชนิดที่เห็น
- เอกสารขนส่ง: ระยะทาง กม./km ให้ map ตามชนิดรถ ถ้าแยกขาเข้า/ออกไม่ได้ใช้ pickup_km
- ถ้าพบข้อมูลกิจกรรมที่ใช้คำนวณ Carbon อย่างน้อยหนึ่งค่า ต้องคืน fields อย่างน้อย 1 รายการ
- หน่วยภาษาไทย เช่น "หน่วย", "ลบ.ม.", "กก.", "ลิตร", "กม." ต้องตีความเป็นหน่วยมาตรฐานได้
- ห้ามคืน fields=[] เพียงเพราะเอกสารไม่มีคำว่า Carbon หรือ GHG; บิลสาธารณูปโภค/เชื้อเพลิงเป็นข้อมูลกิจกรรม Carbon โดยตรง

รหัส ef_key ที่อนุญาต:
${allowedKeys.join(', ')}

ความหมาย:
diesel_l=ดีเซลลิตร
petrol_l=เบนซิน/แก๊สโซฮอล์ลิตร
lpg_kg=LPG กก.
ng_kg=ก๊าซธรรมชาติ กก.
wood_kg=ฟืน/ชีวมวล กก.
kwh=ไฟฟ้าจาก Grid kWh
solar_kwh=ไฟฟ้า Solar kWh
water_m3=น้ำ m3
waste_kg=ขยะ กก.
pickup_in_km=รถกระบะขาเข้า km
pickup_out_km=รถกระบะขาออก km
pickup_km=รถกระบะที่แยกขาเข้า/ออกไม่ได้ km
truck6_km=รถ 6 ล้อ km
truck10_km=รถ 10 ล้อ km
coffee_wet_kg=กาแฟ Wet/เชอร์รี่/ผลสด kg
coffee_dry_kg=กาแฟ Dry/กะลา/เมล็ดแห้ง kg

กฎสำคัญเพิ่มเติม:
- 1 ภาพอาจมีหลาย activity ให้คืน fields ทุกค่าที่พบ
- ถ้าพบไฟฟ้า เชื้อเพลิง น้ำ ขนส่ง กาแฟ ของเสีย อย่างน้อย 1 ค่า ให้ relevant=true
- อย่าใช้ยอดเงินบาทเป็น activity value
- อ่านหน่วยไทย: หน่วย=kWh เมื่อเป็นบิลไฟ, ลบ.ม.=m3, กก.=kg, กม.=km, ลิตร=L
- เอกสารไม่จำเป็นต้องมีคำว่า Carbon/GHG
โหมดเอกสาร AUTO:
- จำแนกประเภทเอกสารจากภาพเอง
- ผู้ใช้สามารถอัปโหลดหลายบิลคนละประเภทพร้อมกัน
- คืน doc_type ที่ตรวจพบจริงของภาพนั้น
ตอบตาม schema เท่านั้น`;

      const schema = {
        type:'OBJECT',
        properties:{
          relevant:{type:'BOOLEAN'},
          reject_reason:{type:'STRING'},
          doc_type:{type:'STRING'},
          date:{type:'STRING', nullable:true},
          fields:{
            type:'ARRAY',
            items:{
              type:'OBJECT',
              properties:{
                key:{type:'STRING'},
                value:{type:'NUMBER'},
                unit:{type:'STRING'},
                ef_key:{type:'STRING', enum:allowedKeys}
              },
              required:['key','value','unit','ef_key']
            }
          },
          notes:{type:'STRING'}
        },
        required:['relevant','reject_reason','doc_type','fields','notes']
      };

      const apiUrl =
        `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(MODEL)}:generateContent`;

      const {r,data} = await withAIQueue(async()=>{
        const r = await fetch(apiUrl,{
          method:'POST',
          headers:{
            'x-goog-api-key':GEMINI_API_KEY,
            'Content-Type':'application/json'
          },
          body:JSON.stringify({
            contents:[{
              role:'user',
              parts:[
                {inlineData:{mimeType:img.mimeType,data:img.data}},
                {text:prompt}
              ]
            }],
            generationConfig:{
              responseMimeType:'application/json',
              responseSchema:schema
            }
          })
        });
        let data={};
        try{ data=await r.json(); }catch{}
        if(!r.ok){
          const message=data?.error?.message || `Gemini API HTTP ${r.status}`;
          if(r.status===429){
            const sec=parseRetrySeconds(data);
            aiRetryUntil=Date.now()+(sec*1000);
            setAIStatus('waiting',message);
          }else if(r.status===401 || r.status===403){
            setAIStatus('offline','API Key ไม่ถูกต้องหรือไม่มีสิทธิ์ใช้งาน');
          }else if(r.status>=500){
            setAIStatus('offline',message);
          }
          const err=new Error(message); err.httpStatus=r.status; throw err;
        }
        return {r,data};
      });

      const text = extractText(data);
      if(!text) throw new Error('Gemini ไม่ส่งผลลัพธ์กลับมา');

      let out;
      try { out = JSON.parse(text); }
      catch { throw new Error('Gemini ส่ง JSON ที่อ่านไม่ได้'); }

      if(out.relevant === false && (!Array.isArray(out.fields) || out.fields.length===0)){
        return send(res,422,{
          error: out.reject_reason || 'เอกสารนี้ไม่เกี่ยวข้องกับ Carbon Assessment กรุณาอัปโหลดบิลหรือเอกสารที่เกี่ยวกับพลังงาน เชื้อเพลิง น้ำ กาแฟ ขนส่ง ของเสีย หรือกิจกรรมที่ใช้คำนวณคาร์บอน',
          irrelevant_document:true,
          doc_type:out.doc_type || 'unrelated'
        });
      }

      out.fields = (Array.isArray(out.fields) ? out.fields : [])
        .filter(f => allowedKeys.includes(f.ef_key) &&
          Number.isFinite(Number(f.value)) && Number(f.value) >= 0)
        .map(f => ({
          key:String(f.key || f.ef_key),
          value:Number(f.value),
          unit:String(f.unit || ''),
          ef_key:f.ef_key
        }));

      return send(res,200,out);
    }catch(e){
      const status = e?.httpStatus===429 ? 429 : (e?.httpStatus===401 || e?.httpStatus===403 ? e.httpStatus : 500);
      return send(res,status,{
        error:e?.message || 'Gemini Vision อ่านเอกสารไม่สำเร็จ',
        ai_status:aiStatus,
        retry_after:retrySeconds()
      });
    }
  }

  let requested = decodeURIComponent((req.url || '/').split('?')[0]);
  if(requested === '/') requested = '/carbon_assessment_gemini.html';
  const safe = path.basename(requested);
  const fp = path.join(ROOT,safe);

  if(!fs.existsSync(fp)) return send(res,404,'Not found','text/plain; charset=utf-8');
  const ext = path.extname(fp);
  return send(res,200,fs.readFileSync(fp),MIME[ext] || 'application/octet-stream');
});

server.listen(PORT, '0.0.0.0', ()=>{
  console.log(`Carbon Assessment + Gemini Vision`);
  console.log(`เปิดเว็บ: http://localhost:${PORT}`);
  console.log(`Model: ${MODEL}`);
});
