# recwar-relay

RecWar'ın oda listesi ve mesaj aktarma sunucusu. Oyun dosyası içermez; maçı odayı kuranın bilgisayarı hesaplar; o çıkınca sunucu maçı bağlantısı en iyi oyuncuya devreder.

**Render:** New > Web Service > bu depo. Language `Node`, Build Command `npm install`, Start Command `npm start`, Instance Type **Free**.

- Aylık çıkış trafiği yaklaşık 4 GB'a ulaşınca yeni oda açılmaz (`LIMIT_GB` ortam değişkeni ile değişir). Sayaç yaklaşıktır.
- Tarayıcıda adres açılınca oda sayısı ve o ayki tahmini trafik görünür.
- Yerelde denemek için: `npm install`, `npm start`, oyunda Host: `ws://127.0.0.1:8080`
