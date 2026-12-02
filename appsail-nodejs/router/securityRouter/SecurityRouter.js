import Express from "express";
import fileUpload from "express-fileupload";
import {
  getSecurityList,
  getSecurityDetails,
  updateSecurityClassification,
  previewClassificationFile,
  applyClassificationFile,
} from "../../controller/security/securityController.js";

const router = Express.Router();

const classificationUpload = fileUpload({
  limits: { fileSize: 5 * 1024 * 1024, files: 1 },
  abortOnLimit: true,
  responseOnLimit: JSON.stringify({ message: "File is larger than the 5 MB limit." }),
});

router.get("/list", getSecurityList);
router.get("/details", getSecurityDetails);
router.post("/classification", updateSecurityClassification);
router.post("/classification/preview", classificationUpload, previewClassificationFile);
router.post("/classification/apply", classificationUpload, applyClassificationFile);

export default router;
