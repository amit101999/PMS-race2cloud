import Express from "express";
import {
  getClientList,
  getClientDetails,
  getClientNominees,
} from "../../controller/client/clientController.js";

const router = Express.Router();

router.get("/list", getClientList);
router.get("/details", getClientDetails);
router.get("/nominees", getClientNominees);

export default router;
