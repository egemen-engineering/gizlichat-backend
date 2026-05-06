const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');

// ============ CORS ve NETWORK AYARLARI ============
const server = http.createServer((req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    
    if (req.method === 'OPTIONS') {
        res.writeHead(200);
        res.end();
        return;
    }
    
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ 
            durum: 'ok', 
            odaSayisi: odalar.size,
            kullaniciSayisi: kullaniciOturumlari.size
        }));
    } else {
        res.writeHead(404);
        res.end('Not Found');
    }
});

// ============ BELLEK İÇİ DEPOLAMA ============
const odalar = new Map();
const kullaniciOturumlari = new Map();
const rateLimits = new Map();
const ipBaglantilari = new Map();
const raporSkorlari = new Map();
const banliKullanicilar = new Set();
const banliIPler = new Set();

// ============ YAPILANDIRMA ============
const ODA_INAKTIF_SURESI = 60 * 60 * 1000;
const MESAJ_LIMITI = 10;
const MAX_BAGLANTI_IP = 10;
const MAX_KULLANICI_PER_ODA = 50;
const RAPOR_ESIGI = 3;

// ============ RATE LIMIT ============
function rateLimitKontrol(ip) {
    const simdi = Date.now();
    let limit = rateLimits.get(ip);
    
    if (!limit || simdi > limit.sifirlamaZamani) {
        rateLimits.set(ip, { sayac: 1, sifirlamaZamani: simdi + 1000 });
        return true;
    }
    
    if (limit.sayac >= MESAJ_LIMITI) {
        return false;
    }
    
    limit.sayac++;
    return true;
}

// ============ IP BAĞLANTI KONTROLÜ ============
function ipBaglantiKontrol(ip) {
    const baglantiSayisi = ipBaglantilari.get(ip) || 0;
    if (baglantiSayisi >= MAX_BAGLANTI_IP) {
        return false;
    }
    ipBaglantilari.set(ip, baglantiSayisi + 1);
    
    setTimeout(() => {
        const mevcut = ipBaglantilari.get(ip) || 0;
        if (mevcut > 0) {
            ipBaglantilari.set(ip, mevcut - 1);
        }
    }, 60000);
    
    return true;
}

// ============ BAN SİSTEMİ ============
function kullaniciBanla(userId, sebep, ip) {
    if (banliKullanicilar.has(userId)) return;
    
    banliKullanicilar.add(userId);
    if (ip) banliIPler.add(ip);
    
    const oturum = kullaniciOturumlari.get(userId);
    if (oturum && oturum.ws.readyState === WebSocket.OPEN) {
        oturum.ws.send(JSON.stringify({ 
            tip: 'banlandi', 
            sebep: sebep
        }));
        oturum.ws.close();
    }
    
    console.log(`🔨 BAN: ${userId} (${ip}) - ${sebep}`);
}

function raporEkle(reportEdilenId, reportEdenId, odaId, ip) {
    const raporSayisi = (raporSkorlari.get(reportEdilenId) || 0) + 1;
    raporSkorlari.set(reportEdilenId, raporSayisi);
    
    console.log(`⚠️ Rapor #${raporSayisi}: ${reportEdilenId}`);
    
    if (raporSayisi >= RAPOR_ESIGI) {
        kullaniciBanla(reportEdilenId, `${RAPOR_ESIGI} rapor`, ip);
        return true;
    }
    return false;
}

// ============ ODA KODU OLUŞTUR ============
function odaKoduOlustur() {
    return crypto.randomBytes(3).toString('hex');
}

// ============ INAKTİF ODALARI TEMİZLE ============
setInterval(() => {
    const simdi = Date.now();
    for (const [odaId, oda] of odalar.entries()) {
        if (simdi - oda.sonAktivite > ODA_INAKTIF_SURESI && oda.kullanicilar.size === 0) {
            odalar.delete(odaId);
            console.log(`🗑️ Silinen oda: ${odaId}`);
        }
    }
}, 60000);

// ============ ODAYA YAYIN ============
function odayaYayinla(odaId, mesaj, haricKullaniciId = null) {
    const oda = odalar.get(odaId);
    if (!oda) return;
    
    const mesajStr = JSON.stringify(mesaj);
    for (const [kullaniciId, ws] of oda.kullanicilar.entries()) {
        if (kullaniciId !== haricKullaniciId && ws.readyState === WebSocket.OPEN && !banliKullanicilar.has(kullaniciId)) {
            ws.send(mesajStr);
        }
    }
}

// ============ WEBSOCKET SUNUCUSU ============
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
    const clientIP = req.headers['x-forwarded-for'] || req.socket.remoteAddress;
    console.log(`🔌 Yeni bağlantı: ${clientIP}`);
    
    if (banliIPler.has(clientIP)) {
        ws.send(JSON.stringify({ tip: 'hata', mesaj: 'IP adresiniz banlanmıştır' }));
        ws.close();
        return;
    }
    
    if (!ipBaglantiKontrol(clientIP)) {
        ws.send(JSON.stringify({ tip: 'hata', mesaj: 'Çok fazla bağlantı' }));
        ws.close();
        return;
    }
    
    let kullaniciId = null;
    let aktifOdaId = null;
    
    ws.on('message', (data) => {
        try {
            const mesaj = JSON.parse(data);
            console.log(`📨 ${clientIP} -> ${mesaj.tip}`);
            
            if (!rateLimitKontrol(clientIP)) {
                ws.send(JSON.stringify({ tip: 'hata', mesaj: 'Rate limit aşıldı' }));
                return;
            }
            
            switch (mesaj.tip) {
                case 'odaOlustur':
                    odaOlustur(ws, mesaj, clientIP);
                    break;
                case 'katil':
                    katil(ws, mesaj, clientIP);
                    break;
                case 'mesaj':
                    mesajGonder(ws, mesaj);
                    break;
                case 'raporEt':
                    raporEt(ws, mesaj, clientIP);
                    break;
                default:
                    ws.send(JSON.stringify({ tip: 'hata', mesaj: 'Bilinmeyen tip' }));
            }
        } catch (error) {
            console.error('Parse hatası:', error);
            ws.send(JSON.stringify({ tip: 'hata', mesaj: 'Geçersiz format' }));
        }
    });
    
    ws.on('close', () => {
        console.log(`🔌 Bağlantı kapandı: ${clientIP}`);
        if (kullaniciId && aktifOdaId) {
            const oda = odalar.get(aktifOdaId);
            if (oda) {
                oda.kullanicilar.delete(kullaniciId);
                kullaniciOturumlari.delete(kullaniciId);
                odayaYayinla(aktifOdaId, {
                    tip: 'kullanici_ayrildi',
                    kullaniciId: kullaniciId,
                    zaman: Date.now()
                });
                oda.sonAktivite = Date.now();
            }
        }
    });
    
    // ============ ODA OLUŞTURMA ============
    function odaOlustur(ws, mesaj, ip) {
        let { takmaAd, cihazId } = mesaj;
        
        if (!takmaAd || takmaAd.trim() === '') {
            takmaAd = `Ziyaretci_${Math.floor(Math.random() * 10000)}`;
        }
        takmaAd = takmaAd.substring(0, 20);
        
        const odaId = odaKoduOlustur();
        const yeniKullaniciId = crypto.randomUUID();
        
        odalar.set(odaId, {
            kullanicilar: new Map(),
            mesajlar: [],
            sonAktivite: Date.now()
        });
        
        const oda = odalar.get(odaId);
        oda.kullanicilar.set(yeniKullaniciId, ws);
        
        kullaniciId = yeniKullaniciId;
        aktifOdaId = odaId;
        ws.userId = yeniKullaniciId;
        
        kullaniciOturumlari.set(yeniKullaniciId, { ws, takmaAd, odaId, ip, cihazId });
        
        ws.send(JSON.stringify({
            tip: 'oda_olusturuldu',
            odaId: odaId,
            kullaniciId: yeniKullaniciId,
            takmaAd: takmaAd
        }));
        
        console.log(`✨ ${takmaAd} yeni oda oluşturdu: ${odaId}`);
    }
    
    // ============ KATILMA ============
    function katil(ws, mesaj, ip) {
        let { odaId, takmaAd, cihazId } = mesaj;
        
        if (!takmaAd || takmaAd.trim() === '') {
            takmaAd = `Ziyaretci_${Math.floor(Math.random() * 10000)}`;
        }
        takmaAd = takmaAd.substring(0, 20);
        
        const oda = odalar.get(odaId);
        if (!oda) {
            ws.send(JSON.stringify({ tip: 'hata', mesaj: 'Oda bulunamadı' }));
            return;
        }
        
        const yeniKullaniciId = crypto.randomUUID();
        
        kullaniciId = yeniKullaniciId;
        aktifOdaId = odaId;
        ws.userId = yeniKullaniciId;
        
        kullaniciOturumlari.set(yeniKullaniciId, { ws, takmaAd, odaId, ip, cihazId });
        oda.kullanicilar.set(yeniKullaniciId, ws);
        oda.sonAktivite = Date.now();
        
        ws.send(JSON.stringify({
            tip: 'katilindi',
            kullaniciId: yeniKullaniciId,
            odaId: odaId,
            takmaAd: takmaAd,
            gecmis: oda.mesajlar?.slice(-50) || []
        }));
        
        odayaYayinla(odaId, {
            tip: 'kullanici_katildi',
            kullaniciId: yeniKullaniciId,
            takmaAd: takmaAd,
            zaman: Date.now()
        }, yeniKullaniciId);
        
        console.log(`✅ ${takmaAd} ${odaId} odasına katıldı`);
    }
    
    // ============ MESAJ GÖNDERME ============
    function mesajGonder(ws, mesaj) {
        const { metin, odaId } = mesaj;
        const kullaniciId = ws.userId;
        
        if (!metin || !odaId || !kullaniciId) return;
        
        const oturum = kullaniciOturumlari.get(kullaniciId);
        if (!oturum || oturum.odaId !== odaId) return;
        
        const oda = odalar.get(odaId);
        if (!oda) return;
        
        const chatMesaji = {
            tip: 'mesaj',
            kullaniciId: kullaniciId,
            takmaAd: oturum.takmaAd,
            metin: metin.substring(0, 500),
            zaman: Date.now(),
            mesajId: crypto.randomUUID()
        };
        
        if (!oda.mesajlar) oda.mesajlar = [];
        oda.mesajlar.push(chatMesaji);
        if (oda.mesajlar.length > 100) oda.mesajlar.shift();
        
        oda.sonAktivite = Date.now();
        odayaYayinla(odaId, chatMesaji);
        console.log(`💬 ${oturum.takmaAd}: ${metin.substring(0, 30)}`);
    }
    
    // ============ RAPOR ============
    function raporEt(ws, mesaj, ip) {
        const { raporEdilenId } = mesaj;
        ws.send(JSON.stringify({
            tip: 'rapor_onayi',
            mesaj: 'Raporunuz alındı'
        }));
        console.log(`⚠️ Rapor: ${raporEdilenId}`);
    }
});

// ============ SUNUCUYU BAŞLAT ============
const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
    console.log(`
╔══════════════════════════════════════════════╗
║   🔴 GİZLİCHAT SUNUCUSU HAZIR               ║
╠══════════════════════════════════════════════╣
║   📡 WebSocket: ws://0.0.0.0:${PORT}         ║
║   📱 Telefon: ws://192.168.137.1:${PORT}     ║
║   👥 Max kişi/oda: ${MAX_KULLANICI_PER_ODA}                    ║
║   ⏰ Oda ömrü: 1 saat                        ║
╚══════════════════════════════════════════════╝
    `);
});