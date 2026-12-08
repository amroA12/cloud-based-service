# دليل تشغيل المشروع على AWS (خطوة بخطوة)

> كل الأوامر جاهزة للنسخ. المنطقة: **eu-north-1 (Stockholm)**.

## 0) قبل ما نبدأ
- نزّل ملف المشروع **cloud-based-service.zip** على جهازك.

## 1) افتح CloudShell وارفع الملف
- في كونسول AWS اضغط أيقونة **>_** فوق، أو اكتب CloudShell في البحث.
- تأكد إنه المنطقة **Stockholm (eu-north-1)**.
- من زر **Actions** فوق على اليمين اختار **Upload file**، واختار ملف `cloud-based-service.zip`.

## 2) أنشئ كل إشي بأمر واحد
```bash
unzip -o cloud-based-service.zip
cd cloud-based-service
WORKERS=2 bash deploy/setup_aws.sh
```
- `WORKERS=2` لأول تجربة (جهازين بس توفيراً للرصيد). للتجربة الكاملة استخدموا `WORKERS=8`، وإذا الأجهزة موجودة بيكمّل الناقص بس.
- السكربت بيعمل: S3 bucket، وبيرفع الكود عليه، وجدولين DynamoDB، وصلاحية IAM للأجهزة، وSecurity Group، وجهاز Master، والـ Workers.
- في الآخر بيطبع رابط الموقع.

## 3) استنى 5 إلى 7 دقائق
- افتح **http://IP:8080**: لازم تشوف **8 Workers** حالتهم **ALIVE**.
- افتح **http://IP:8501**: هاد موقع المشروع.

## 4) نزّل بيانات Covertype وسجّلها (مرة وحدة)
- EC2 ← Instances ← اختار **spark-master** ← **Connect** ← **EC2 Instance Connect** ← Connect.
- انسخ الأوامر:
```bash
bash /opt/sparkapp/code/deploy/run.sh tools/get_covertype.py --out /opt/sparkapp/covertype.csv
bash /opt/sparkapp/code/deploy/run.sh tools/add_dataset.py /opt/sparkapp/covertype.csv
```
- إذا بدنا بيانات أكبر عشان التسريع يبين على 8 أجهزة (نذكر هالشي في التقرير):
```bash
bash /opt/sparkapp/code/deploy/run.sh tools/get_covertype.py --repeat 10 --out /opt/sparkapp/covertype_x10.csv
bash /opt/sparkapp/code/deploy/run.sh tools/add_dataset.py /opt/sparkapp/covertype_x10.csv
```

## 5) شغّل Job من الموقع
1. صفحة **New job**: اختار البيانات، والتنظيف، والمهام الأربع، وعدد الـ Workers.
2. اضغط **Submit job**.
3. صفحة **Jobs**: تابع الحالة (queued ← running ← completed).
4. صفحة **Results**: النتائج والتحميل.

## 6) قياس الأداء (1، 2، 4، 8 أجهزة)
- صفحة **Performance** ← Start a new benchmark ← اختار Job ناجح ← Start.
- رح يشغّل كل حجم **3 مرات** ويحسب المتوسط وSpeedup وEfficiency، ويرسم الرسوم.
- ⚠️ لا تشغّلوا Jobs ثانية وقت القياس.
- نزّلوا `results.csv` و`charts.png` للتقرير.

## 7) ⚠️ طفّي الأجهزة بعد ما تخلصوا
```bash
cd ~/cloud-based-service
bash deploy/cluster.sh stop
```
- للتشغيل مرة ثانية: `bash deploy/cluster.sh start`، والـ IP بيتغير، فالسكربت بيطبع الرابط الجديد.
- لمعرفة الحالة: `bash deploy/cluster.sh status`

## 8) تحديث الكود بعد أي تعديل
1. ارفع النسخة الجديدة على CloudShell وفكّها (زي الخطوة 1 و2)، وبعدين:
```bash
cd ~/cloud-based-service
bash deploy/push_code.sh
```
2. على الـ Master (EC2 Instance Connect):
```bash
sudo bash /opt/sparkapp/code/deploy/update_app.sh
```

## حل المشاكل
| المشكلة | الأمر (على الجهاز نفسه) |
|---|---|
| الموقع ما فتح | `sudo tail -50 /var/log/spark-setup.log` |
| حالة الموقع | `sudo systemctl status sparkapp` |
| حالة Spark Master | `sudo systemctl status spark-master` |
| Worker مش ظاهر | على الـ Worker: `sudo systemctl status spark-worker` |
| سجل Job معين | `cat /opt/sparkapp/logs/<job id>.log` |
